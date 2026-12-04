use streamgres::model::query::*;

use ComparisonOperator::EQ;

/// Shorthand for a single `column = value` leaf [`Where`].
fn c(column: &str, value: i32) -> Where {
    Where::condition(column, EQ, value)
}

/// Builds the expected [`Disjunct`] of `column = value` conditions.
fn disjunct(pairs: &[(&str, i32)]) -> Disjunct {
    Disjunct {
        conditions: pairs
            .iter()
            .map(|(column, value)| Condition::new(*column, EQ, *value))
            .collect(),
    }
}

/// A lone leaf condition normalizes to exactly one one-condition disjunct.
#[test]
fn single_condition_is_one_singleton_disjunct() {
    assert_eq!(c("a", 1).to_dnf(), vec![disjunct(&[("a", 1)])]);
}

/// OR children concatenate their disjuncts, and AND distributes over OR:
/// `(a OR b) AND (c OR d)` yields the cross product `ac, ad, bc, bd`.
#[test]
fn or_concatenates_and_distributes_over_and() {
    let or = Where::OR(vec![c("a", 1), c("b", 2)]);
    assert_eq!(
        or.to_dnf(),
        vec![disjunct(&[("a", 1)]), disjunct(&[("b", 2)])]
    );

    let cross = Where::AND(vec![
        Where::OR(vec![c("a", 1), c("b", 2)]),
        Where::OR(vec![c("c", 3), c("d", 4)]),
    ]);
    assert_eq!(
        cross.to_dnf(),
        vec![
            disjunct(&[("a", 1), ("c", 3)]),
            disjunct(&[("a", 1), ("d", 4)]),
            disjunct(&[("b", 2), ("c", 3)]),
            disjunct(&[("b", 2), ("d", 4)]),
        ]
    );
}

/// The boolean identities: TRUE (`AND(vec![])`) is one empty disjunct,
/// FALSE (`OR(vec![])`) is no disjuncts, `x AND FALSE` annihilates to
/// FALSE, and `x OR TRUE` keeps its vacuous disjunct.
#[test]
fn identities_true_false_and_annihilation() {
    assert_eq!(Where::AND(vec![]).to_dnf(), vec![disjunct(&[])]);
    assert_eq!(Where::OR(vec![]).to_dnf(), Vec::<Disjunct>::new());
    assert_eq!(
        Where::AND(vec![c("x", 1), Where::OR(vec![])]).to_dnf(),
        Vec::<Disjunct>::new()
    );
    assert_eq!(
        Where::OR(vec![c("x", 1), Where::AND(vec![])]).to_dnf(),
        vec![disjunct(&[("x", 1)]), disjunct(&[])]
    );
}

/// `a AND a` must require ONE match, not two — the disjunct's length is
/// the engine's exact firing threshold.
#[test]
fn duplicate_condition_in_a_conjunction_collapses() {
    assert_eq!(
        Where::AND(vec![c("a", 1), c("a", 1)]).to_dnf(),
        vec![disjunct(&[("a", 1)])]
    );
}
