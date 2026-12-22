---
title: Roadmap and changelog
description: "What is being built in Streamgres, the fixes waiting for review, and what shipped each month, with changes that need action when you upgrade."
---

**Last updated:** 22 December 2026

## Roadmap

In no fixed order, and without dates. When something ships, it moves to the changelog below.

### Being built

| | What it gives you |
| --- | --- |
| Change notifications in the library | - `on_change`: watch a query and receive only the rows that entered, changed or left<br />- Planned for crate version 0.2.0 |
| Open benchmark | - The same app, workload and metrics for each sync engine, which anyone can run<br />- Results so far: [Performance](/docs/project/benchmarks/) |
| Aggregates | - Live `GROUP BY` and `COUNT` on the server |
| Streamgres client | - A protocol and client of its own, in design<br />- Today, apps connect with [Zero clients](/docs/build/zero-clients/) |

### Fixes in review

| Fix | Without it |
| --- | --- |
| Retry a query that failed once ([#77](https://github.com/juspay/streamgres/pull/77)) | - Later requests for it in the same client group get no rows and no error |
| Refill a page when an update moves a row down ([#67](https://github.com/juspay/streamgres/pull/67)) | - An `ORDER BY … LIMIT` page can show a row that no longer belongs in it |
| Leave out rows of inheriting tables ([#57](https://github.com/juspay/streamgres/pull/57)) | - Rows of a table that uses `INHERITS` show under its parent, then go stale |
| Read custom types through PgBouncer ([#76](https://github.com/juspay/streamgres/pull/76)) | - Reads of enum and extension types can fail with transaction pooling |
| Remove abandoned replication slots ([#42](https://github.com/juspay/streamgres/pull/42)) | - Slots left by a stopped server are removed only at the next start, and only if you [turn that on](/docs/operate/postgres/#replication-slots) |

### Not started

- **Sharding by table**, so that one process can use more than one engine thread.
- **TLS to PostgreSQL** from the server.
- **More SQL:** see what is [not supported yet](/docs/reference/queries/#at-a-glance).
- **Fuzzing and long soak tests** against PostgreSQL, with published results.

Need one of these, or something else? [Open an issue](https://github.com/juspay/streamgres/issues) with the query you want to run.

## Changelog

The server has no version numbers yet: each change below is on `main`. **Action needed** marks a change that can stop an existing setup from working.

### December 2026

**Server**

- A subscription with a smaller `LIMIT` can use the rows of a larger one that is already live, instead of reading PostgreSQL ([#66](https://github.com/juspay/streamgres/pull/66)).
- Exact values for `numeric`, microsecond timestamps, `bytea`, JSON and arrays, from first read to last update ([#43](https://github.com/juspay/streamgres/pull/43)).
- Any publication shape works, including tables outside `public` ([#48](https://github.com/juspay/streamgres/pull/48)).
- **Fixed:** range filters such as `price > 10` missed rows whose value is `NaN` ([#78](https://github.com/juspay/streamgres/pull/78)).
- **Action needed:** connections are accepted only as the user your application server names. Your query endpoint must return `userID` ([#62](https://github.com/juspay/streamgres/pull/62), [how](/docs/build/app-server/#who-a-connection-is)).
- **Action needed:** the publication must stream all four kinds of change, with `publish_via_partition_root = true`. A row filter on a served table, or a column list that leaves columns out, stops startup ([#48](https://github.com/juspay/streamgres/pull/48)).

**Library**

- **0.1.2** (4 December): removed the old names of `load_live`.
- **0.1.1** (4 December): `load_and_sync` is now `load_live`.
- **0.1.0** (1 December): first release on [crates.io](https://crates.io/crates/streamgres).

### October 2026

The repository opened on 7 October, and the project took the name Streamgres.

- Startup creates the schema, publication and triggers it needs, and checks the ones already there ([#29](https://github.com/juspay/streamgres/pull/29)).
- Joins on several columns at once.
- Joins are planned from PostgreSQL's own estimates, without running anything ([#18](https://github.com/juspay/streamgres/pull/18)).
- Reads can go through PgBouncer ([#23](https://github.com/juspay/streamgres/pull/23)).
- A slow write endpoint no longer delays a client's other messages ([#7](https://github.com/juspay/streamgres/pull/7)).
- Each row is prepared for sending once, however many clients receive it.
- The server image has no shell or package manager ([#30](https://github.com/juspay/streamgres/pull/30)).
- A load test that measures the whole server: latency, cores and memory ([#10](https://github.com/juspay/streamgres/pull/10)).
- **Security:** a client can no longer send its own query definition or choose the server's endpoints. Both come from your application server and configuration ([#4](https://github.com/juspay/streamgres/pull/4)).
- **Security:** a write sent for another client group is dropped ([#16](https://github.com/juspay/streamgres/pull/16)).
- **Fixed:** a client could lose a large column value when a read raced an update.
- **Action needed:** settings are now named `STREAMGRES_*` ([#9](https://github.com/juspay/streamgres/pull/9)).

### September 2026

- The WebSocket server, which Zero clients connect to.
- Changes streamed from PostgreSQL's logical replication.
- Joins at any depth, `EXISTS`, and `ORDER BY` / `LIMIT` pages that refill.
- New tables and columns picked up while the server runs.
- Clients that return after a short disconnect are sent only what they missed.
- Prometheus metrics, structured logs, and a warm start after a deploy.

### August 2026

- First working engine: queries are indexed by their conditions, and each write is matched against that index.
