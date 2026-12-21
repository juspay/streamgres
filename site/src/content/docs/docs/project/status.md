---
title: Status
description: What works in Streamgres today, its limitations, and what is being built next.
---

Streamgres is built in the open. This page says what works today and what does not, so you can decide whether it fits.

## Works today

- Live queries with filters, `ORDER BY` / `LIMIT` windows, joins and `EXISTS`
- Shared views for identical queries
- Consistent initial reads at the engine's write-ahead log position
- A primary, logical replica or physical standby as the source
- Live schema changes: new tables, and new columns with a constant default
- The server: Zero protocol v51, Prometheus metrics, OTLP push, structured logs, health and readiness endpoints, graceful shutdown
- The engine as a Rust library (not yet published to crates.io)

## Limitations

| Limitation | Effect |
| --- | --- |
| No history across server restarts | A client that reconnects after missing changes starts a fresh sync |
| Other schema changes stop the server | Any schema change besides a new table or a new column with a constant default stops the server with a message naming the change; once restarted, it serves the new schema |
| One engine thread | It is the throughput limit per process; sharding by table is future work |
| No projections | Every subscription holds full rows |
| Filters are not capped in size | A pathological `OR` of `AND`s can be large after normalization |
| Unsupported SQL | `LIKE` / `ILIKE`, `NOT EXISTS`, JSON operators, aggregates |

## Being built

- **Library:** publishing the crate to crates.io
- **Benchmark:** an open, reproducible benchmark across sync engines; see [Benchmarks](/docs/project/benchmarks/)
- **Engine:** aggregates (`GROUP BY`, `COUNT`), change notifications with previous values
- **Client:** Streamgres's own protocol and client, in design

Progress and design discussions are on [GitHub](https://github.com/juspay/streamgres).
