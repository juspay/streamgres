//! Whether a row satisfies a filter, any comparison touching `NULL` being false except the null tests.

use crate::model::{ComparisonOperator, Condition, RowData, Value, Where};

/// Evaluates `filter` against a row, short-circuiting, with every `EXISTS` leaf false.
pub fn evaluate(filter: &Where, row: &RowData, evaluated: &mut u64) -> bool {
    evaluate_with(filter, row, evaluated, &|_| false)
}

/// [`evaluate`] with `EXISTS` leaves answered by `exists`.
pub fn evaluate_with(
    filter: &Where,
    row: &RowData,
    evaluated: &mut u64,
    exists: &dyn Fn(&Condition) -> bool,
) -> bool {
    match filter {
        Where::Condition(c) if c.comparison_operator == ComparisonOperator::Exists => {
            *evaluated += 1;
            exists(c)
        }
        Where::Condition(c) => eval_condition(c, row, evaluated),
        Where::And(children) => children
            .iter()
            .all(|child| evaluate_with(child, row, evaluated, exists)),
        Where::Or(children) => children
            .iter()
            .any(|child| evaluate_with(child, row, evaluated, exists)),
    }
}

/// Evaluates one leaf, a `NULL` in a `NOT IN` list making it never true and a composite compared only whole.
pub fn eval_condition(cond: &Condition, row: &RowData, evaluated: &mut u64) -> bool {
    *evaluated += 1;

    use ComparisonOperator::*;
    if cond.column.is_composite() && !matches!(cond.comparison_operator, Eq | Neq | In | NotIn) {
        return false;
    }
    match cond.comparison_operator {
        Is => return cond.value.is_null() && row.get(&cond.column).is_none_or(Value::is_null),
        IsNot => {
            return cond.value.is_null()
                && row
                    .get(&cond.column)
                    .is_some_and(|actual| !actual.is_null());
        }
        Exists => return false,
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
        Eq => actual.loose_eq(&cond.value),
        Neq => !actual.loose_eq(&cond.value),
        Gt => matches!(
            actual.compare(&cond.value),
            Some(std::cmp::Ordering::Greater)
        ),
        Gte => matches!(
            actual.compare(&cond.value),
            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
        ),
        Lt => matches!(actual.compare(&cond.value), Some(std::cmp::Ordering::Less)),
        Lte => matches!(
            actual.compare(&cond.value),
            Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
        ),
        In => match &cond.value {
            Value::List(items) => items.iter().any(|item| actual.loose_eq(item)),
            Value::Set(set) => set.contains(actual),
            _ => false,
        },
        NotIn => match &cond.value {
            Value::List(items) => {
                !items.iter().any(Value::is_null) && !items.iter().any(|item| actual.loose_eq(item))
            }
            Value::Set(set) => !set.contains(actual),
            _ => false,
        },
        Is | IsNot | Exists => false,
    }
}

#[cfg(test)]
#[path = "predicate_tests.rs"]
mod tests;
