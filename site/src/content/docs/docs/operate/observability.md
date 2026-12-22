---
title: Observability
description: "Metrics, logs and alerts for the Streamgres server: how to turn them on, what to watch, and how to find the queries to fix."
---

The server reports through three channels:

| Channel | How to get it |
| --- | --- |
| Metrics, pushed | - Set `OTEL_EXPORTER_OTLP_ENDPOINT`<br />- OTLP/HTTP to your collector |
| Metrics, scraped | - Set `STREAMGRES_ENABLE_ADMIN_ENDPOINTS=true`<br />- Prometheus format at `GET /metrics` |
| Logs | - Always on, on stderr<br />- `text` or `json` (the image sets `json`) |

:::caution[Admin endpoints have no authentication]
`/metrics` and `/stats` are served on the public port when enabled. Enable them only on a trusted network; otherwise push over OTLP.
:::

Recording never slows the server: metrics are atomic counters and histograms with no locks, and log lines go through a bounded queue. A full queue drops lines and counts them in `log_dropped_total`, so a flood is visible but never blocks a thread that serves clients.

## Quick setup

Push metrics to an OpenTelemetry collector:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
OTEL_METRICS_EXPORTER=otlp
OTEL_LOGS_EXPORTER=none        # or otlp, to send log lines too
OTEL_METRIC_EXPORT_INTERVAL=15000
STREAMGRES_LOG_FORMAT=json
```

These are the standard OpenTelemetry variables, so a zero-cache deployment's collector settings work unchanged. All of them are under [Exporter settings](#exporter-settings).

## Metric names

Names start with `STREAMGRES_METRICS_PREFIX`, which is `xyne_sync` by default for compatibility with existing dashboards. Set `STREAMGRES_METRICS_PREFIX=streamgres` for `streamgres_*` names. This page uses the default.

- Durations are histograms in seconds (`_bucket`, `_sum`, `_count`).
- Counters end in `_total`.
- Everything else is a gauge.

## What to watch first

These answer "is it healthy?" at a glance:

| Question | Metric |
| --- | --- |
| Do changes reach clients fast? | - `xyne_sync_end_to_end_seconds`: commit arrival to socket |
| Is the change feed keeping up? | - `xyne_sync_feed_lag_seconds`: PostgreSQL commit to the engine<br />- `xyne_sync_feed_heartbeat_age_seconds`: time since PostgreSQL was last heard |
| Is the engine thread saturated? | - `rate(xyne_sync_engine_busy_seconds_total[5m])`: near 1 means saturated |
| Are queries being refused? | - `xyne_sync_queries_refused_total{reason}` |
| Are queries close to the read limit? | - `xyne_sync_read_rows_max / xyne_sync_read_row_limit` |
| How much memory? | - `xyne_sync_process_rss_bytes`<br />- `xyne_sync_rows_held{table}` |
| Are clients re-downloading everything? | - `xyne_sync_connects_total{owed="start_over"}` |

## Metrics reference

### Subscribing (select)

| Metric | Measures |
| --- | --- |
| `xyne_sync_transform_seconds` | - One round trip to the application server's query endpoint |
| `xyne_sync_transforms_total{result}` | - `hit`: served from the transform cache<br />- `miss`: sent to the application server<br />- `error` |
| `xyne_sync_plan_seconds` | - Planning one query |
| `xyne_sync_estimate_seconds` | - One planner estimate on PostgreSQL |
| `xyne_sync_hydrate_seconds{kind}` | - Subscribe to rows present<br />- `cold`: read from PostgreSQL<br />- `warm`: served from rows already held |
| `xyne_sync_read_seconds`, `xyne_sync_read_rows` | - One storage read: time, rows |
| `xyne_sync_reads_total{outcome}` | - `issued`, `landed`, `refused`<br />- `shared`: served by an identical query, no read |
| `xyne_sync_queries_refused_total{reason}` | - `unsupported`: e.g. `LIKE`, `NOT EXISTS`<br />- `plan_limit`: no bounded plan<br />- `read_limit`: read over the row limit<br />- `read_timeout`, `other` |
| `xyne_sync_read_rows_max`, `xyne_sync_read_row_limit` | - Largest read in the last minute or two<br />- The configured `STREAMGRES_ROW_LIMIT` |
| `xyne_sync_query_read_rows_max{name,table}` | - Largest read per query name, for reads over half the limit |
| `xyne_sync_window_refills_total` | - Refill reads by drained [windows](/docs/reference/queries/#limited-lists) |
| `xyne_sync_subscriptions`, `xyne_sync_trees` | - What the engine holds |

### Changes (update)

| Metric | Measures |
| --- | --- |
| `xyne_sync_feed_lag_seconds` | - PostgreSQL commit to the engine taking it up |
| `xyne_sync_feed_decode_seconds` | - Decoding one transaction |
| `xyne_sync_engine_step_seconds{step="write"}` | - Routing one transaction |
| `xyne_sync_end_to_end_seconds` | - The whole path inside the server |
| `xyne_sync_feed_transactions_total`, `xyne_sync_feed_writes_total` | - What came through the feed |
| `xyne_sync_writes_impacting_total` | - Writes that changed at least one subscription |
| `xyne_sync_client_updates_total{op}` | - Row adds and deletes sent to clients |
| `xyne_sync_feed_lsn`, `xyne_sync_feed_heartbeat_age_seconds` | - Feed position<br />- Time since PostgreSQL was last heard |
| `xyne_sync_engine_inbox`, `xyne_sync_groups_inbox{shard}` | - Queue depths, sampled |
| `xyne_sync_partial_rows_sent_total` | - Rows sent with a TOASTed value missing<br />- Should stay 0 |

### Writes (mutation)

| Metric | Measures |
| --- | --- |
| `xyne_sync_push_seconds` | - The mutate endpoint's round trip |
| `xyne_sync_pushes_total{result}` | - `ok`, `failed` |
| `xyne_sync_mutation_ack_seconds` | - Push to the client's acknowledgement, through PostgreSQL and the feed |
| `xyne_sync_mutation_results_total`, `xyne_sync_mutation_cleanups_total` | - Refused-mutation results recorded and cleaned up |

### Connections, memory and process

| Metric | Measures |
| --- | --- |
| `xyne_sync_connections_open` | - Open sockets |
| `xyne_sync_connections_total{event,reason}` | - `opened`, `closed`, `refused`<br />- `reason="client_schema"`: client built for another schema<br />- `reason="user"`: not vouched for by the application server |
| `xyne_sync_connects_total{owed}` | - What a reconnect needed: `nothing`, `state`, `log`, or `start_over` (a full re-download) |
| `xyne_sync_client_groups`, `xyne_sync_clients` | - What the server holds |
| `xyne_sync_rows_held{table}` | - Rows in memory per table |
| `xyne_sync_process_rss_bytes` | - Resident memory |
| `xyne_sync_thread_cpu_seconds_total{thread}` | - CPU per thread: `engine`, `groups`, `reads`, `server`, `feed` and others |
| `xyne_sync_plan_cache_entries`, `xyne_sync_transform_cache_entries` | - Cache sizes |
| `xyne_sync_log_dropped_total` | - Log lines dropped by a full queue |

`GET /stats` (admin endpoints only) has the same numbers as JSON, plus the list of refused queries described [below](#find-the-queries-to-rewrite).

## Logs

Text lines look like `HH:MM:SS.mmm LEVEL [thread] message key=value …`. JSON lines are one object each: `{"ts","level","thread","msg", …fields}`.

| Event | Level | What it tells you |
| --- | --- | --- |
| `server up`, `feed connected`, `ready` | info | - Startup progress, slot and position |
| `connection opened` / `closed` | info | - Who, from where, for how long, and why it closed |
| `client told to start over` | info | - A client must re-download, and why |
| `connection refused` | warn | - `SchemaVersionNotSupported`, with the first mismatches |
| `query refused` | warn | - Query name, hash, reason kind, and the reason in full |
| `heavy read` | info, warn from 80% | - A read over half the row limit, with its query |
| `slow query` | warn | - Hydration slower than `STREAMGRES_SLOW_QUERY_MS` |
| `page capped` | warn | - A page served short of its limit |
| `read past its time` | warn | - A read or count over `STREAMGRES_READ_TIMEOUT_MS` |
| `feed lag` | warn | - Commit to engine over 5 s, once a minute |
| `change feed silent` | warn | - Feed connection dead; the slot is reopened |
| `summary` | info, every minute | - Connections, rows held, memory, engine busy %, feed lag, cache hit rates, refusals |

`debug` adds `query hydrated`, `query planned`, `transaction routed` and `push forwarded`. It costs throughput, so use it only to investigate.

## Alerts

A starting set, in PromQL:

```text
# A query is near the row limit: narrow it before it is refused.
xyne_sync_read_rows_max / xyne_sync_read_row_limit >= 0.8

# A query was refused.
increase(xyne_sync_queries_refused_total[5m]) > 0

# The engine thread is nearly saturated. It caps the write rate of one process.
rate(xyne_sync_engine_busy_seconds_total[5m]) > 0.7

# Changes reach clients late.
histogram_quantile(0.99, sum by (le) (rate(xyne_sync_end_to_end_seconds_bucket[5m]))) > 0.5

# The feed is behind PostgreSQL, or silent.
histogram_quantile(0.99, sum by (le) (rate(xyne_sync_feed_lag_seconds_bucket[5m]))) > 5
xyne_sync_feed_heartbeat_age_seconds > 90

# Memory: set the number to 75% of the container's limit.
xyne_sync_process_rss_bytes > 6e9

# Clients built for another schema are being turned away.
increase(xyne_sync_connections_total{event="refused"}[5m]) > 0
```

On a standby whose primary writes nothing at all, `feed_heartbeat_age_seconds` grows even though nothing is wrong.

## Find the queries to rewrite

A refused query is one the application should not ask as written, such as a whole table read to show a count, or a `LIKE` search.

- **In metrics:** `xyne_sync_queries_refused_total{reason}` counts them, and `xyne_sync_query_read_rows_max{name,table}` names the queries close to the limit.
- **In logs:** each `query refused` and `heavy read` event names the query.
- **In `/stats`:** `refused_queries` lists every refused query name since startup, most refused first, with how often, when last, and the last reason in full.

[When a query is refused](/docs/reference/queries/#when-a-query-is-refused) lists each reason and its fix.

## Exporter settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | - Collector's OTLP/HTTP base URL<br />- Setting it turns on metrics and logs |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, `…_LOGS_ENDPOINT` | unset | - One signal's full URL; turns that signal on |
| `OTEL_METRICS_EXPORTER`, `OTEL_LOGS_EXPORTER` | `otlp` once an endpoint is set | - `otlp` or `none` |
| `OTEL_TRACES_EXPORTER` | | - Accepted and ignored: no traces |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/json` | - Always OTLP/HTTP with JSON<br />- `grpc` is noted at startup and not used |
| `OTEL_EXPORTER_OTLP_HEADERS` | none | - `k=v,k=v`, e.g. an authorization header |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | `10000` | - One request's limit, ms |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | - Metrics period, ms |
| `OTEL_BLRP_SCHEDULE_DELAY`, `…_MAX_EXPORT_BATCH_SIZE`, `…_MAX_QUEUE_SIZE` | `1000`, `512`, `2048` | - Log batching |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | `streamgres`, none | - Resource; version and host are added |
| `OTEL_SDK_DISABLED` | `false` | - `true` turns the push off |

A slow or missing collector costs a dropped batch and one warning a minute, never a wait. The exporter reports on itself with `xyne_sync_otel_metric_exports_total`, `xyne_sync_otel_export_failures_total` and `xyne_sync_otel_logs_dropped_total`.

Server-side log and sampling settings (`STREAMGRES_LOG`, `STREAMGRES_LOG_FORMAT`, `STREAMGRES_SLOW_QUERY_MS`, `STREAMGRES_METRICS_INTERVAL_MS`) are in the [configuration reference](/docs/reference/configuration/#logs-metrics-and-profiling).
