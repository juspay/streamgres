---
title: Benchmarks
description: How Streamgres performance is measured today, and the open benchmark across sync engines being built.
---

## Current numbers

From the benchmark harness and load scripts in the repository, on one Apple M4 Max:

| Measure | Result |
| --- | --- |
| Routing a write | 0.9 / 1.7 / 3.7 µs at 100 / 1 000 / 10 000 subscriptions |
| Registering a subscription | 1.5–7.4 µs, flat as subscriptions grow |
| One channel watched by 200 clients, over the wire | 1 000 updates/s (200 000 client rows/s), every row delivered, 28 ms median and 34 ms p99 commit-to-client latency, 1.2 cores |
| Writes spread over 20 channels, over the wire | 7 400 updates/s, every row delivered, 1.7 cores |

:::caution
These are single runs on a shared workstation. Treat them as relative numbers, not as a comparison with other systems.
:::

## Run them yourself

Engine benchmarks (routing, registration, windows, joins):

```bash
cargo run --release --bin bench
```

The load bench runs the whole server over the wire under a production-shaped load, and reports CPU, cores by thread, memory and commit-to-client latency at the median, 90th and 99th percentile. It needs a PostgreSQL with `wal_level = logical` and a database with `bench` in its name, whose tables it drops and recreates:

```bash
cargo build --release --bin server
STREAMGRES_PG_DSN=postgresql://postgres@localhost:5432/streamgres_bench \
  cargo run --release --bin load -- --connections 200 --duration 60
```

The options (clients, users, channels, write rate, rows per transaction, churn, body sizes) are listed at the top of `src/bin/load.rs`.

## An open benchmark for sync engines

No sync engine publishes a reproducible benchmark that compares engines. We are building one in public:

- **Spec first:** the workloads, metrics and rules are published and reviewed before any results.
- **Same setup for every engine:** the same app, data and named cloud hardware.
- **Reproducible:** one command per engine, pinned versions, raw results published.
- **Measured:** time to first result, commit-to-client latency (p50 / p95 / p99), memory per client and per query, fan-out, and reconnect time.
- **Fair:** other engines' teams are invited to review and correct their setup; results where Streamgres loses are shown too.

Follow and comment on the spec on [GitHub](https://github.com/juspay/streamgres).
