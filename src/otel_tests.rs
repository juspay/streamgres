use super::*;
use crate::metric::Catalogue;
use std::collections::HashMap;

/// A configuration from `vars`.
fn config(vars: &[(&str, &str)]) -> Config {
    let vars: HashMap<String, String> = vars
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    Config::from_lookup(|key| vars.get(key).cloned())
}

/// The block of settings the sandbox gives the reference server turns metrics on
/// and leaves logs off, every five seconds, to the collector's
/// `/v1/metrics`; with nothing set nothing is sent.
#[test]
fn the_settings_the_ref_server_runs_with_are_read_the_same() {
    let sandbox = config(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4318"),
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"),
        ("OTEL_METRICS_EXPORTER", "otlp"),
        ("OTEL_TRACES_EXPORTER", "none"),
        ("OTEL_LOGS_EXPORTER", "none"),
        ("OTEL_METRIC_EXPORT_INTERVAL", "5000"),
    ]);
    assert_eq!(
        sandbox
            .metrics
            .as_ref()
            .map(|endpoint| endpoint.url.as_str()),
        Some("http://otel-collector:4318/v1/metrics")
    );
    assert_eq!(sandbox.logs, None);
    assert_eq!(sandbox.interval, Duration::from_secs(5));
    assert!(sandbox.notes.is_empty());
    assert!(
        sandbox
            .resource
            .contains(&("service.name".to_owned(), "streamgres".to_owned()))
    );

    let unset = config(&[]);
    assert!(!unset.enabled());
    assert_eq!(unset.interval, Duration::from_secs(60));
}

/// The endpoint alone turns both signals on; a signal's own endpoint is
/// used as it is; headers and resource attributes are decoded; the
/// service name overrides the resource's; the SDK switch turns all
/// off; grpc is said not to be spoken.
#[test]
fn endpoints_headers_and_the_resource_follow_the_specification() {
    let both = config(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/")]);
    assert_eq!(
        both.metrics.as_ref().map(|e| e.url.as_str()),
        Some("http://collector:4318/v1/metrics")
    );
    assert_eq!(
        both.logs.as_ref().map(|e| e.url.as_str()),
        Some("http://collector:4318/v1/logs")
    );

    let own = config(&[
        (
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
            "https://logs.example/otlp/v1/logs",
        ),
        (
            "OTEL_EXPORTER_OTLP_HEADERS",
            "authorization=Bearer%20abc,x-scope=team",
        ),
        ("OTEL_EXPORTER_OTLP_LOGS_HEADERS", "x-logs=1"),
        ("OTEL_SERVICE_NAME", "streamgres-sandbox"),
        (
            "OTEL_RESOURCE_ATTRIBUTES",
            "service.name=ignored,deployment.environment=sandbox",
        ),
    ]);
    assert_eq!(own.metrics, None);
    let logs = own.logs.expect("logs on");
    assert_eq!(logs.url, "https://logs.example/otlp/v1/logs");
    assert_eq!(logs.headers, vec![("x-logs".to_owned(), "1".to_owned())]);
    assert!(
        own.resource
            .contains(&("service.name".to_owned(), "streamgres-sandbox".to_owned()))
    );
    assert!(
        own.resource
            .contains(&("deployment.environment".to_owned(), "sandbox".to_owned()))
    );

    let headers = config(&[
        ("OTEL_METRICS_EXPORTER", "otlp"),
        (
            "OTEL_EXPORTER_OTLP_HEADERS",
            "authorization=Bearer%20abc,x-scope=team",
        ),
    ]);
    let metrics = headers.metrics.expect("metrics on");
    assert_eq!(metrics.url, "http://localhost:4318/v1/metrics");
    assert_eq!(
        metrics.headers[0],
        ("authorization".to_owned(), "Bearer abc".to_owned())
    );

    let off = config(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318"),
        ("OTEL_SDK_DISABLED", "true"),
    ]);
    assert!(!off.enabled());

    let grpc = config(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4317"),
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
        ("OTEL_LOGS_EXPORTER", "console"),
    ]);
    assert!(grpc.metrics.is_some());
    assert_eq!(grpc.logs, None);
    assert_eq!(grpc.notes.len(), 2, "{:?}", grpc.notes);
}

/// A counter is a cumulative monotonic sum from the start, a gauge a
/// gauge, and a histogram's buckets are each their own count, adding up
/// to the count, with 64-bit integers written as strings.
#[test]
fn metrics_are_encoded_as_the_protocol_has_them() {
    let mut catalogue = Catalogue::default();
    catalogue.point(
        "x_total",
        Kind::Counter,
        "",
        "things",
        vec![("result", "hit".to_owned())],
        Value::Int(3),
    );
    catalogue.point("x_open", Kind::Gauge, "", "", Vec::new(), Value::Float(1.5));
    catalogue.point(
        "x_seconds",
        Kind::Histogram,
        "s",
        "how long",
        vec![("kind", "cold".to_owned())],
        Value::Distribution {
            bounds: vec![0.5, 1.0],
            cumulative: vec![1, 3],
            count: 4,
            sum: 6.5,
            max: 4.0,
        },
    );
    let resource = vec![("service.name".to_owned(), "streamgres".to_owned())];
    let body = metrics_request(&resource, &catalogue.into_metrics(), 1_000, 2_000, 3_000);
    let scope = &body["resourceMetrics"][0]["scopeMetrics"][0];
    assert_eq!(
        body["resourceMetrics"][0]["resource"]["attributes"][0]["value"]["stringValue"],
        "streamgres"
    );
    let counter = &scope["metrics"][0];
    assert_eq!(counter["name"], "x_total");
    assert_eq!(counter["sum"]["isMonotonic"], true);
    assert_eq!(counter["sum"]["aggregationTemporality"], 2);
    let point = &counter["sum"]["dataPoints"][0];
    assert_eq!(point["asInt"], "3");
    assert_eq!(point["startTimeUnixNano"], "1000");
    assert_eq!(point["timeUnixNano"], "3000");
    assert_eq!(point["attributes"][0]["key"], "result");
    assert_eq!(
        scope["metrics"][1]["gauge"]["dataPoints"][0]["asDouble"],
        1.5
    );
    let histogram = &scope["metrics"][2];
    assert_eq!(histogram["unit"], "s");
    let point = &histogram["histogram"]["dataPoints"][0];
    assert_eq!(point["bucketCounts"], json!(["1", "2", "1"]));
    assert_eq!(point["explicitBounds"], json!([0.5, 1.0]));
    assert_eq!(point["count"], "4");
    assert_eq!(point["startTimeUnixNano"], "2000");
}

/// A log line becomes a record: the level as a severity, the message
/// as the body, the thread and the fields as typed attributes.
#[test]
fn log_lines_are_encoded_as_records() {
    let line = Line {
        at: chrono::DateTime::from_timestamp(1_700_000_000, 5).expect("a time"),
        level: Level::Warn,
        thread: "streamgres-server".to_owned(),
        message: "heavy read".to_owned(),
        fields: vec![
            ("name", "channelMessages".to_owned()),
            ("rows", "16000".to_owned()),
            ("ok", "true".to_owned()),
        ],
    };
    let body = logs_request(&[], &[line]);
    let record = &body["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0];
    assert_eq!(record["severityNumber"], 13);
    assert_eq!(record["severityText"], "WARN");
    assert_eq!(record["body"]["stringValue"], "heavy read");
    assert_eq!(record["timeUnixNano"], "1700000000000000005");
    assert_eq!(
        record["attributes"][0]["value"]["stringValue"],
        "streamgres-server"
    );
    assert_eq!(record["attributes"][2]["value"]["intValue"], "16000");
    assert_eq!(record["attributes"][3]["value"]["boolValue"], true);
}
