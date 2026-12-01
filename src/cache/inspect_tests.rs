use super::*;

/// A trace prints who answered, how long it took, its rows and why memory did not answer.
#[test]
fn a_trace_prints_who_answered_and_why() {
    let trace = Trace {
        served: Served::Postgres,
        reason: Some("the query is loading into memory".to_owned()),
        rows: 3,
        took: Duration::from_millis(2),
        lag: None,
    };
    assert_eq!(
        trace.to_string(),
        "postgres in 2ms, 3 rows (the query is loading into memory)"
    );
}
