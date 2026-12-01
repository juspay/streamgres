use super::*;

/// Buckets are four per octave and their lower bounds are monotonic,
/// so a percentile lands within a fifth of the true value.
#[test]
fn buckets_are_quarter_octaves() {
    assert_eq!(bucket_of(0), 0);
    assert_eq!(bucket_of(1), 1);
    assert_eq!(bucket_of(2), 5);
    assert_eq!(bucket_of(3), 5);
    assert_eq!(bucket_of(4), 9);
    assert_eq!(bucket_of(5), 10);
    assert_eq!(bucket_of(7), 12);
    assert_eq!(bucket_of(8), 13);
    let used = |index: usize| (index - 1) / 4 >= 2 || (index - 1).is_multiple_of(4);
    let mut previous = 0;
    for index in (1..BUCKETS).filter(|index| used(*index)) {
        assert!(lower_bound(index) > previous, "at {index}");
        assert_eq!(bucket_of(lower_bound(index)), index, "at {index}");
        previous = lower_bound(index);
    }
    let histogram = Histogram::new();
    for micros in 1..=1000u64 {
        histogram.record(Duration::from_micros(micros));
    }
    let summary = histogram.summary();
    assert_eq!(summary.count, 1000);
    assert!((448..=512).contains(&summary.p50_us), "{summary:?}");
    assert!((896..=1000).contains(&summary.p99_us), "{summary:?}");
    assert_eq!(summary.max_us, 1000);
    assert_eq!(histogram.at_most(1000), 1000);
    assert!(
        (500..=640).contains(&histogram.at_most(500)),
        "{}",
        histogram.at_most(500)
    );
    histogram.reset();
    assert_eq!(histogram.summary().count, 0);
}

#[test]
fn the_exposition_has_cumulative_buckets_counters_and_gauges() {
    let stats = Stats::new();
    for ms in [1u64, 5, 20, 400] {
        stats.hydrate_cold.record(Duration::from_millis(ms));
    }
    stats.read_rows.record_value(75);
    stats.transform_hits.fetch_add(3, Ordering::Relaxed);
    stats.connections_open.store(7, Ordering::Relaxed);
    stats.publish_footprint(Footprint {
        subscriptions: 12,
        trees: 4,
        rows_by_table: vec![("messages".to_owned(), 900)],
    });
    stats.publish_core_cpu(vec![(3, 1.5)]);
    stats.publish_thread_core_cpu(vec![("engine".to_owned(), 3, 1.5)]);
    stats.publish_thread_core(vec![("engine".to_owned(), 4242, 3)]);
    stats.publish_thread_migrations(vec![("engine".to_owned(), 7)]);
    let text = stats.prometheus();
    let line = |needle: &str| {
        text.lines()
            .find(|line| line.starts_with(needle))
            .unwrap_or_else(|| panic!("no line starting with {needle}\n{text}"))
            .to_owned()
    };
    assert_eq!(
        line("streamgres_hydrate_seconds_bucket{kind=\"cold\",le=\"0.0025\"}"),
        "streamgres_hydrate_seconds_bucket{kind=\"cold\",le=\"0.0025\"} 1"
    );
    assert_eq!(
        line("streamgres_hydrate_seconds_bucket{kind=\"cold\",le=\"0.025\"}"),
        "streamgres_hydrate_seconds_bucket{kind=\"cold\",le=\"0.025\"} 3"
    );
    assert_eq!(
        line("streamgres_hydrate_seconds_bucket{kind=\"cold\",le=\"+Inf\"}"),
        "streamgres_hydrate_seconds_bucket{kind=\"cold\",le=\"+Inf\"} 4"
    );
    assert_eq!(
        line("streamgres_hydrate_seconds_count{kind=\"cold\"}"),
        "streamgres_hydrate_seconds_count{kind=\"cold\"} 4"
    );
    assert_eq!(
        line("streamgres_hydrate_seconds_sum{kind=\"cold\"}"),
        "streamgres_hydrate_seconds_sum{kind=\"cold\"} 0.426"
    );
    assert_eq!(
        line("streamgres_read_rows_bucket{le=\"100\"}"),
        "streamgres_read_rows_bucket{le=\"100\"} 1"
    );
    assert_eq!(
        line("streamgres_read_rows_bucket{le=\"50\"}"),
        "streamgres_read_rows_bucket{le=\"50\"} 0"
    );
    assert_eq!(
        line("streamgres_transforms_total{result=\"hit\"}"),
        "streamgres_transforms_total{result=\"hit\"} 3"
    );
    assert_eq!(
        line("streamgres_connections_open "),
        "streamgres_connections_open 7"
    );
    assert_eq!(
        line("streamgres_subscriptions "),
        "streamgres_subscriptions 12"
    );
    assert_eq!(
        line("streamgres_rows_held{table=\"messages\"}"),
        "streamgres_rows_held{table=\"messages\"} 900"
    );
    assert_eq!(
        line("streamgres_core_cpu_seconds_total{core=\"3\"}"),
        "streamgres_core_cpu_seconds_total{core=\"3\"} 1.5"
    );
    assert_eq!(
        line("streamgres_thread_core_cpu_seconds_total{"),
        "streamgres_thread_core_cpu_seconds_total{thread=\"engine\",core=\"3\"} 1.5"
    );
    assert_eq!(
        line("streamgres_thread_core{"),
        "streamgres_thread_core{thread=\"engine\",tid=\"4242\"} 3"
    );
    assert_eq!(
        line("streamgres_thread_migrations_total{"),
        "streamgres_thread_migrations_total{thread=\"engine\"} 7"
    );
    let cumulative: Vec<u64> = text
        .lines()
        .filter(|line| line.starts_with("streamgres_hydrate_seconds_bucket{kind=\"cold\""))
        .map(|line| line.rsplit(' ').next().unwrap().parse().unwrap())
        .collect();
    assert!(
        cumulative.windows(2).all(|pair| pair[0] <= pair[1]),
        "{cumulative:?}"
    );
    assert_eq!(
        text.matches("# TYPE streamgres_engine_step_seconds histogram")
            .count(),
        1,
        "one TYPE line per metric"
    );
    let json = stats.json();
    assert_eq!(json["held"]["subscriptions"], 12);
    assert_eq!(json["counts"]["transform_hits"], 3);
    assert_eq!(json["gauges"]["connections_open"], 7);
}

#[test]
fn metric_names_use_the_configured_prefix() {
    let stats = Stats::with_metric_prefix("acme".to_owned());
    stats.transform_hits.fetch_add(1, Ordering::Relaxed);
    let text = stats.prometheus();
    assert!(text.contains("acme_transforms_total{result=\"hit\"} 1"));
    assert!(text.contains("# TYPE acme_engine_step_seconds histogram"));
    assert!(!text.contains("streamgres_"));
}

#[test]
fn a_push_is_acknowledged_by_the_mutation_id_that_covers_it() {
    let stats = Stats::new();
    let c1m3 = stats.push_sent("c1", 3);
    let c1m4 = stats.push_sent("c1", 4);
    let c2m1 = stats.push_sent("c2", 1);
    stats.push_backend_accepted("c1", 3, c1m3);
    stats.push_backend_accepted("c1", 4, c1m4);
    stats.push_backend_accepted("c2", 1, c2m1);
    stats.lmid_seen("c1", 3);
    assert_eq!(
        stats.mutation_ack.summary().count,
        1,
        "only the mutation at or below the id"
    );
    stats.lmid_seen("c1", 9);
    assert_eq!(stats.mutation_ack.summary().count, 2);
    stats.lmid_seen("c3", 9);
    assert_eq!(
        stats.mutation_ack.summary().count,
        2,
        "an unknown client acknowledges nothing"
    );
    stats.lmid_seen("c2", 1);
    assert_eq!(stats.mutation_ack.summary().count, 3);
    assert!(
        stats.pushes.lock().unwrap().is_empty(),
        "everything acknowledged is forgotten"
    );
}

#[test]
fn the_summary_line_reports_rates_since_the_previous_snapshot() {
    let stats = Stats::new();
    let before = stats.snapshot();
    stats.transactions.fetch_add(20, Ordering::Relaxed);
    stats.transform_hits.fetch_add(3, Ordering::Relaxed);
    stats.transform_misses.fetch_add(1, Ordering::Relaxed);
    stats.engine_step.record(Duration::from_millis(500));
    let (message, fields) = stats.summary_line(&before, Duration::from_secs(10));
    assert_eq!(message, "summary");
    let field = |key: &str| {
        fields
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.clone())
            .unwrap()
    };
    assert_eq!(field("transactions_per_s"), "2.0");
    assert_eq!(field("transform_hit_pct"), "75.0");
    assert_eq!(field("engine_busy_pct"), "5.0");
}
/// A refusal is classed by its reason, counted under its class, and
/// reported by query name with its last reason, most refused first.
#[test]
fn refusals_are_classed_counted_and_reported_by_name() {
    let stats = Stats::new();
    let plan =
        "the query would read more than 100000 rows into memory (messages holds more than 100000)";
    let read = "a read on `collection_items` returned more than 100000 rows";
    assert_eq!(stats.note_refusal("bigJoin", plan), "plan_limit");
    assert_eq!(stats.note_refusal("kbRoot", read), "read_limit");
    assert_eq!(stats.note_refusal("kbRoot", read), "read_limit");
    assert_eq!(
        stats.note_refusal("search", "ILIKE is not supported (a condition on `name`)"),
        "unsupported"
    );
    assert_eq!(
        stats.note_refusal(
            "uneven",
            "a join of `items` to `links` names 2 parent columns and 1 child columns"
        ),
        "unsupported"
    );
    assert_eq!(
        stats.note_refusal(
            "odd",
            "counting the rows of tickets failed: connection reset"
        ),
        "other"
    );
    assert_eq!(
        stats.note_refusal("slow", "a read on `messages` took longer than 10000 ms"),
        "read_timeout"
    );
    let refused = stats.refused_queries();
    assert_eq!(refused[0].0, "kbRoot");
    assert_eq!(refused[0].1.count, 2);
    assert_eq!(refused[0].1.kind, "read_limit");
    assert_eq!(refused.len(), 6);
    let text = stats.prometheus();
    assert!(text.contains("streamgres_queries_refused_total{reason=\"read_limit\"} 2"));
    assert!(text.contains("streamgres_queries_refused_total{reason=\"read_timeout\"} 1"));
    assert!(text.contains("streamgres_queries_refused_total{reason=\"plan_limit\"} 1"));
    assert!(text.contains("streamgres_queries_refused_total{reason=\"unsupported\"} 2"));
    let json = stats.json();
    assert_eq!(json["refused_queries"][0]["name"], "kbRoot");
    assert_eq!(json["refused_queries"][0]["reason"], read);
}

/// A read is counted against the row limit: the largest of the window
/// is a gauge that survives one rotation, reads at half and at four
/// fifths of the limit are counted apart, and a heavy read is reported
/// under its query's name with the largest read and its table.
#[test]
fn reads_are_measured_against_the_row_limit() {
    let stats = Stats::new();
    stats.read_row_limit.store(1_000, Ordering::Relaxed);
    assert_eq!(stats.heavy_read_rows(), Some(500));
    for rows in [10, 499, 500, 799, 800, 1_000] {
        stats.note_read(rows);
    }
    assert_eq!(stats.reads_over_half.load(Ordering::Relaxed), 4);
    assert_eq!(stats.reads_over_80.load(Ordering::Relaxed), 2);
    assert_eq!(stats.read_rows_max(), 1_000);
    stats.rotate_read_peak();
    stats.note_read(20);
    assert_eq!(
        stats.read_rows_max(),
        1_000,
        "the window before still shows"
    );
    stats.rotate_read_peak();
    assert_eq!(stats.read_rows_max(), 20);

    assert_eq!(
        stats.note_heavy_read("channelMessages", "messages", 600),
        60
    );
    assert_eq!(
        stats.note_heavy_read("channelMessages", "conversations", 900),
        90
    );
    assert_eq!(stats.note_heavy_read("kbRoot", "collection_items", 500), 50);
    let heavy = stats.heavy_queries();
    assert_eq!(heavy[0].0, "channelMessages");
    assert_eq!((heavy[0].1.rows, heavy[0].1.count), (900, 2));
    assert_eq!(heavy[0].1.table, "conversations");

    let text = stats.prometheus();
    assert!(text.contains("streamgres_read_row_limit 1000\n"));
    assert!(text.contains("streamgres_reads_near_limit_total{over=\"50\"} 4\n"));
    assert!(text.contains("streamgres_reads_near_limit_total{over=\"80\"} 2\n"));
    assert!(text.contains(
        "streamgres_query_read_rows_max{name=\"channelMessages\",table=\"conversations\"} 900\n"
    ));
    assert!(text.contains("streamgres_query_heavy_reads_total{name=\"kbRoot\"} 1\n"));
    let json = stats.json();
    assert_eq!(json["heavy_queries"][0]["percent_of_limit"], 90);
    assert_eq!(json["gauges"]["read_row_limit"], 1_000);

    let unlimited = Stats::new();
    unlimited.note_read(5_000_000);
    assert_eq!(unlimited.heavy_read_rows(), None);
    assert_eq!(unlimited.reads_over_half.load(Ordering::Relaxed), 0);
}
