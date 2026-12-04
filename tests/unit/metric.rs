use streamgres::metric::*;

/// Points of one name share one TYPE line, labels are escaped, and a
/// distribution is written as cumulative buckets, a sum and a count.
#[test]
fn the_text_groups_points_and_writes_distributions() {
    let mut catalogue = Catalogue::default();
    catalogue.point(
        "x_total",
        Kind::Counter,
        "",
        "things",
        vec![("result", "hit".to_owned())],
        Value::Int(3),
    );
    catalogue.point(
        "x_seconds",
        Kind::Histogram,
        "s",
        "",
        vec![("name", "a\"b".to_owned())],
        Value::Distribution {
            bounds: vec![0.5, 1.0],
            cumulative: vec![1, 3],
            count: 4,
            sum: 6.5,
            max: 4.0,
        },
    );
    catalogue.point(
        "x_total",
        Kind::Counter,
        "",
        "things",
        vec![("result", "miss".to_owned())],
        Value::Int(1),
    );
    let metrics = catalogue.into_metrics();
    assert_eq!(metrics.len(), 2);
    assert_eq!(metrics[0].points.len(), 2);
    let text = prometheus(&metrics);
    assert_eq!(text.matches("# TYPE x_total counter").count(), 1);
    assert!(text.contains("# HELP x_total things\n"));
    assert!(text.contains("x_total{result=\"miss\"} 1\n"));
    assert!(text.contains("x_seconds_bucket{name=\"a\\\"b\",le=\"0.5\"} 1\n"));
    assert!(text.contains("x_seconds_bucket{name=\"a\\\"b\",le=\"+Inf\"} 4\n"));
    assert!(text.contains("x_seconds_sum{name=\"a\\\"b\"} 6.5\n"));
    assert!(text.contains("x_seconds_count{name=\"a\\\"b\"} 4\n"));
}
