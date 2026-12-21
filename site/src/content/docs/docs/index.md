---
title: What is Streamgres
description: A subscription-native sync engine for PostgreSQL, written in Rust.
---

Streamgres is a **subscription-native sync engine for PostgreSQL**. You subscribe to a SQL query and keep receiving the *delta*: the rows that entered, left or changed in its result, as soon as the change commits. There is no polling and no re-running of queries.

Every subscription is an **incrementally maintained view**. Streamgres reads PostgreSQL's logical replication stream, and routes each committed change to exactly the views it affects. The cost of a write depends on how many conditions it matches, not on how many subscriptions exist.

## Two ways to use it

| | Library | Server |
| --- | --- | --- |
| What it is | The engine as a Rust crate | A WebSocket sync server in front of PostgreSQL |
| Use it when | You want live query results inside your own service | You want clients to subscribe over the network |
| Start here | [Library quickstart](/docs/start/library/) | [Server quickstart](/docs/start/server/) |

## What it supports

- Filters with `AND`, `OR`, comparisons, `IN`, `IS NULL`
- `ORDER BY` / `LIMIT` windows, refilled from a buffer as rows leave
- `LEFT`, `RIGHT` and `INNER` joins at any depth, and `EXISTS` anywhere in a filter
- Shared views: identical queries share one view and one copy of each row
- A primary, a logical replica or a physical standby as the source
- New tables and columns picked up while running

The full list, with what is not supported yet, is in [Query semantics](/docs/concepts/semantics/) and [Status](/docs/project/status/).

## Where to go next

- **Try it in five minutes:** [Library quickstart](/docs/start/library/), no database needed
- **Understand it:** [How it works](/docs/concepts/how-it-works/)
- **Run it in production:** [Deploy](/docs/operate/deploy/)
