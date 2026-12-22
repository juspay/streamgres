---
title: What is Streamgres
description: An open-source live query and sync engine for PostgreSQL, written in Rust.
---

Streamgres is an open-source **live query and sync engine for PostgreSQL**, written in Rust. Subscribe to a SQL query: you get its rows once, then only the rows that change, moments after each commit.

- **Your PostgreSQL stays the source of truth.** Write to it as you do today, from your app, a job or `psql`. Every live query that the write affects updates.
- **No polling, and no cache to expire.** Streamgres follows PostgreSQL's logical replication stream instead of re-running queries.
- **Many people, one query.** Clients watching the same thing share one result.

It runs in production in [Xyne Spaces](https://xyne.ai). It is young, so read its [limits](/docs/reference/limits/) before you rely on it.

## Two ways to use it

| | Sync server | Rust library |
| --- | --- | --- |
| What it does | - Syncs query results to browsers and apps over a WebSocket | - Keeps query results current in your service's memory |
| Use it for | - Live, local-first style apps with [Zero clients](/docs/build/zero-clients/) | - Rust services that read the same data often |
| Start here | [Sync server quickstart](/docs/start/server/) | [Rust library quickstart](/docs/start/library/) |

## Where to go next

| You want to… | Read |
| --- | --- |
| Decide if it fits | [Why Streamgres](/docs/why/) |
| Understand it in five minutes | [How it works](/docs/concepts/how-it-works/) |
| Check that your queries work | [Supported SQL](/docs/reference/queries/) |
| Replace zero-cache | [Migrate from zero-cache](/docs/build/migrate-from-zero-cache/) |
| Run it for real | [Deploy](/docs/operate/deploy/) |
