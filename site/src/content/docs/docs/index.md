---
title: What is Streamgres
description: Live SQL query results on the PostgreSQL you already run, written in Rust.
---

Streamgres keeps SQL query results live on the PostgreSQL you already run. Subscribe to a `SELECT`, and you get its rows once, then only the rows that enter, leave or change, at the commit they changed. Nothing polls, and nothing re-runs the query.

It reads PostgreSQL's logical replication stream and finds the results each commit affects through indexes of query conditions. Identical queries share one result. [Why Streamgres](/docs/why/) explains the problem it solves.

## Two ways to use it

| | Library | Server |
| --- | --- | --- |
| What it is | A published Rust crate that keeps query results current inside your app | A WebSocket sync server for remote clients |
| Use it when | Your Rust service should read through a live query cache | Clients should subscribe over the network |
| Start here | [Library quickstart](/docs/start/library/) | [Server quickstart](/docs/start/server/) |

## What it supports

- Filters with `AND`, `OR`, comparisons, `IN`, `IS NULL`
- `ORDER BY` / `LIMIT` windows, refilled from a buffer as rows leave
- `LEFT`, `RIGHT` and `INNER` joins at any depth, and `EXISTS` anywhere in a filter
- Shared views: identical queries share one view and one copy of each row
- A primary, logical replica, or physical standby (PostgreSQL 16+) as the source
- New tables and columns picked up while running; new columns with constant defaults are supported

The full list, with what is not supported yet, is in [Query semantics](/docs/concepts/semantics/) and [Status](/docs/project/status/).

## Where to go next

- **Try it in five minutes:** [Library quickstart](/docs/start/library/), no database needed
- **Understand it:** [How it works](/docs/concepts/how-it-works/)
- **Coming from zero-cache:** [Migrate from zero-cache](/docs/integrations/migrate-from-zero-cache/)
- **Run it in production:** [Deploy](/docs/operate/deploy/)
- **Something wrong:** [Troubleshooting](/docs/operate/troubleshooting/)
