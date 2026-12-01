//! Predicate evaluation: does a row satisfy a `Where` tree?
//!
//! NULL semantics follow SQL, collapsed to two-valued logic: any comparison
//! that touches `Null` — the row's value, the condition's value, or a
//! missing column — evaluates to `false`, for every operator including
//! `NEQ` and `NOT_IN`. The null tests are the exception: `IS NULL` holds
//! for a `Null` or missing column and `IS NOT NULL` for a present,
//! non-`Null` one; with any operand but `Null` neither ever holds.
//!
//! Every function threads an `evaluated` counter so callers can observe how
//! much work routing a write actually costs (see `crate::ivm::IvmStats`).

use crate::model::{ComparisonOperator, Condition, RowData, Value, Where};

/// Evaluate a full `Where` tree against a row image; an `EXISTS` leaf is
/// never true here (see [`evaluate_with`] for a caller that can answer
/// it).
///
/// `AND` and `OR` short-circuit, so `evaluated` counts conditions actually
/// looked at, not the size of the tree. `AND(vec![])` is `true`,
/// `OR(vec![])` is `false`.
pub fn evaluate(filter: &Where, row: &RowData, evaluated: &mut u64) -> bool {
    evaluate_with(filter, row, evaluated, &|_| false)
}

/// [`evaluate`] with the `EXISTS` leaves answered by `exists` (the join
/// layer answers them from its per-edge counts when it decides whether a
/// row is shown); every other leaf evaluates as usual.
pub fn evaluate_with(
    filter: &Where,
    row: &RowData,
    evaluated: &mut u64,
    exists: &dyn Fn(&Condition) -> bool,
) -> bool {
    match filter {
        Where::Condition(c) if c.comparison_operator == ComparisonOperator::EXISTS => {
            *evaluated += 1;
            exists(c)
        }
        Where::Condition(c) => eval_condition(c, row, evaluated),
        Where::AND(children) => children
            .iter()
            .all(|child| evaluate_with(child, row, evaluated, exists)),
        Where::OR(children) => children
            .iter()
            .any(|child| evaluate_with(child, row, evaluated, exists)),
    }
}

/// Evaluate a single leaf condition against a row image.
///
/// `IN` / `NOT_IN` expect the condition value to be a [`Value::List`];
/// anything else matches nothing (the parser's job is to reject it earlier).
/// A `Null` inside the list makes `NOT_IN` unsatisfiable, per the
/// module-level NULL rule (SQL agrees: `x NOT IN (a, NULL)` is never true);
/// `IN` needs no such guard — a `Null` element simply never matches.
/// A composite key is compared whole or not at all (`EQ`, `NEQ`, `IN`,
/// `NOT_IN`): it has no order and is never `NULL` as such, since a key
/// with a `NULL` in it simply has no value.
pub fn eval_condition(cond: &Condition, row: &RowData, evaluated: &mut u64) -> bool {
    *evaluated += 1;

    use ComparisonOperator::*;
    if cond.column.is_composite() && !matches!(cond.comparison_operator, EQ | NEQ | IN | NOT_IN) {
        return false;
    }
    match cond.comparison_operator {
        IS => return cond.value.is_null() && row.get(&cond.column).is_none_or(Value::is_null),
        IS_NOT => {
            return cond.value.is_null()
                && row
                    .get(&cond.column)
                    .is_some_and(|actual| !actual.is_null());
        }
        EXISTS => return false,
        _ => {}
    }
    let Some(actual) = cond.column.of(row) else {
        return false;
    };
    let actual = &*actual;
    if actual.is_null() || cond.value.is_null() {
        return false;
    }

    match cond.comparison_operator {
        EQ => actual.loose_eq(&cond.value),
        NEQ => !actual.loose_eq(&cond.value),
        GT => matches!(
            actual.compare(&cond.value),
            Some(std::cmp::Ordering::Greater)
        ),
        GTE => matches!(
            actual.compare(&cond.value),
            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
        ),
        LT => matches!(actual.compare(&cond.value), Some(std::cmp::Ordering::Less)),
        LTE => matches!(
            actual.compare(&cond.value),
            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
        ),
        IN => match &cond.value {
            Value::List(items) => items.iter().any(|item| actual.loose_eq(item)),
            Value::Set(set) => set.contains(actual),
            _ => false,
        },
        NOT_IN => match &cond.value {
            Value::List(items) => {
                !items.iter().any(Value::is_null) && !items.iter().any(|item| actual.loose_eq(item))
            }
            Value::Set(set) => !set.contains(actual),
            _ => false,
        },
        IS | IS_NOT | EXISTS => false,
    }
}

#[cfg(test)]
#[path = "predicate_tests.rs"]
mod tests;
