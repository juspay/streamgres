---
title: What is Streamgres
description: A subscription-native sync engine for PostgreSQL, written in Rust.
---

Streamgres keeps SQL query results live as PostgreSQL data changes. A client subscribes to a query and receives only the rows that enter, leave or change in the result after a commit. It does not poll or rerun the full query for each write.

Each subscription is an **incrementally maintained view**. Streamgres reads PostgreSQL's logical replication stream and uses indexes over query conditions to find affected views. Identical queries can share a view and its rows.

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
