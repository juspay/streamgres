---
title: Troubleshooting
description: "Common problems with the Streamgres server and library, what causes them, and how to fix them."
---

Find the symptom, then the fix. Most problems name themselves in a log line; the event to look for is given with each.

## The server will not start

| Symptom | Cause | Fix |
| --- | --- | --- |
| Startup stops with a mismatch message | - An existing publication, schema or trigger differs from the configured app ID, shard or publication<br />- Existing objects are validated, never replaced | - Do what the message says<br />- Or set `STREAMGRES_APP_ID`, `STREAMGRES_SHARD` and `STREAMGRES_PUBLICATION` to match what exists |
| Startup refuses after an upgrade or a recreated publication | - DDL functions from another version<br />- Or the publication was dropped and recreated, leaving the stored schema stale | - Run `server print-ddl-triggers` and apply its SQL on the primary |
| Permission errors at setup | - `STREAMGRES_MASTER_PG_DSN` is not a superuser | - Use a superuser for the master connection; see [Prepare PostgreSQL](/docs/operate/postgres/) |
| `wal_level` errors | - Logical replication is off | - `ALTER SYSTEM SET wal_level = logical;` and restart PostgreSQL |

## The server starts but never reports ready

`/health` returns `503` until the change feed has passed the first read snapshot and any warm start has run.

- **Allow 60 seconds** in readiness probes.
- **A large `STREAMGRES_PLAN_FILE`** re-plans saved shapes first, for up to `STREAMGRES_WARM_START_MS` (20 s by default).
- **No free replication slots or WAL senders:** raise `max_replication_slots` and `max_wal_senders`; see [Replication slots](/docs/operate/postgres/#replication-slots).

## Clients cannot connect

| Symptom | Cause | Fix |
| --- | --- | --- |
| Every connection refused with `Unauthorized` | - The query endpoint returns no `userID`<br />- The older `handleQueryRequest(handler, schema, request)` form does this | - Use `handleQueryRequest({handler, schema, request, userID})`<br />- See [Who a connection is](/docs/build/app-server/#who-a-connection-is) |
| Some connections refused with `Unauthorized` | - The token belongs to another user than the client's `userID`<br />- Or the client group belongs to another user | - Expected: a group belongs to the user of its first connection |
| Connections refused with `SchemaVersionNotSupported` | - The client was built for a schema the database does not have yet | - Migrate the database before deploying the client |
| The socket fails through a proxy or load balancer | - WebSocket upgrades or headers blocked | - Pass upgrades and `Sec-WebSocket-Protocol`<br />- Allow 128 KB of request headers<br />- Idle timeout of 60 s or more |
| The connection fails at once | - The client's `server` URL lacks the base path | - Include `STREAMGRES_BASE_PATH`: `/zero` by default |

## A query fails, or never loads

The `query refused` log event names the query and the reason. `/stats` lists every refused query since startup.

| Reason (`kind`) | Cause | Fix |
| --- | --- | --- |
| `unsupported` | - `LIKE`, `ILIKE`, `NOT EXISTS`, JSON operators or aggregates | - Rewrite the query; see [Supported SQL](/docs/reference/queries/) |
| `plan_limit` | - No side of a join is small enough to read | - Add a filter or a `LIMIT`; see [Supported SQL](/docs/reference/queries/#when-a-query-is-refused) |
| `read_limit` | - A read returned more than `STREAMGRES_ROW_LIMIT` rows (100,000) | - Narrow the query, or raise the limit if memory allows |
| `read_timeout` | - A read ran past `STREAMGRES_READ_TIMEOUT_MS` (10 s) | - Add the index PostgreSQL would need for the same query |

Only the refused query fails; the rest of the client's queries keep working.

**Slow first results** show as `slow query` warnings. Check that the join columns of child tables are indexed, and set `STREAMGRES_PLAN_FILE` so plans survive restarts.

## Clients download everything again

| When | Cause | Fix |
| --- | --- | --- |
| After every server restart | - State is in memory; there is no history across restarts | - Expected; deploy at quiet times |
| After a short disconnect | - The group's state expired: `STREAMGRES_GROUP_TTL_MS` is one minute by default | - Set it to `3600000` (an hour) in production |
| When moving between servers | - Servers do not share state | - Run one replica, replaced with `strategy: Recreate` |

`xyne_sync_connects_total{owed="start_over"}` counts these re-downloads.

## The server stopped after a schema change

Only new tables and new columns with a constant default are followed while running. Any other change stops the server with a message naming it; after a restart it serves the new schema. See [Schema changes](/docs/operate/schema-changes/).

## Changes arrive late, or stop

| Symptom | Cause | Fix |
| --- | --- | --- |
| `feed lag` warnings | - The engine thread is saturated, or PostgreSQL is behind | - Check `rate(xyne_sync_engine_busy_seconds_total[5m])`<br />- Give the server whole cores with no CPU throttling |
| `change feed silent` warnings | - The replication connection died | - The server reopens its slot by itself<br />- Keep `wal_sender_timeout` set on PostgreSQL |
| Clients never see their writes confirmed | - The publication lacks the `<app>_<shard>.clients` and `.mutations` tables | - Add them to the publication |

## Library: reads always go to PostgreSQL

Check `trace.served` with `.with_trace()`:

- **`Postgres` on the first read** is expected: the query is still loading.
- **`Postgres` on every read:** Streamgres is behind or not ready. Check `status()`.
- **`Unsupported`:** Streamgres can never answer this statement, and the read is an error.
- **`Streamgres::start` fails with SQL in the message:** the publication is missing or does not cover the configured schemas. Run the SQL it gives.

## Still stuck

- **A question:** ask in the help channel on [Discord](https://discord.gg/BXGjTwPUHh).
- **A bug:** open an issue on [GitHub](https://github.com/juspay/streamgres/issues).

Either way, include the log lines around the problem, the query involved, and your PostgreSQL version.
