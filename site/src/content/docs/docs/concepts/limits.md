---
title: Limits
description: "Every limit in Streamgres in one place: what is not supported, each limit's default, and the error you get when you reach it."
---

Streamgres refuses what it cannot keep live, instead of running it another way. A refusal names the query and the reason, and only that query fails.

## Scale

- **One engine thread per process.** It routes every write, so it is the throughput limit. Sharding by table is future work.
- **One server replica.** State is in memory and servers do not share it. See [Deploy](/docs/operate/deploy/).
- **No history across restarts.** After a server restart, every client starts a fresh sync.

## SQL on the server

| Not supported yet | What happens |
| --- | --- |
| `LIKE` / `ILIKE` | - Refused: `unsupported` |
| `NOT EXISTS` | - Refused: `unsupported` |
| JSON operators | - Refused: `unsupported` |
| Aggregates: `GROUP BY`, `COUNT` | - Refused: `unsupported` |
| Projections | - Every subscription holds full rows |
| Joins in SQL text | - The SQL parser takes one table<br />- Multi-table queries come from the client protocol, or are built in code |
| A join without an index on the child's join columns | - Reads are slow, and may time out |

The full list of what works is in [Query semantics](/docs/concepts/semantics/).

## SQL in the library

The published crate parses more SQL than the server:

| Served from memory | Returns `Error::Unsupported` |
| --- | --- |
| - Filters, `ORDER BY`, `LIMIT` / `OFFSET`<br />- `COUNT(*)`<br />- `INNER`, `LEFT` and `RIGHT` joins on equality keys<br />- Integer, boolean, text, UUID, enum, float and JSON columns | - `GROUP BY`<br />- Functions<br />- Anything it cannot answer exactly as PostgreSQL would |

An unsupported query is an error, never sent to PostgreSQL silently. See the [crate docs](https://docs.rs/streamgres/latest/streamgres/).

## Query size

| Limit | Default | When exceeded |
| --- | --- | --- |
| Rows one read may return | 100,000 (`STREAMGRES_ROW_LIMIT`) | - Query refused: `read_limit` |
| Time one read may take | 10 s (`STREAMGRES_READ_TIMEOUT_MS`) | - PostgreSQL cancels it<br />- Query refused: `read_timeout` |
| A join with no bounded plan | — | - Query refused: `plan_limit`<br />- Unless it has a `LIMIT`, which then drives |
| A page that cannot fill | ten rounds of batch reads | - Served short of its `LIMIT`<br />- `page capped` warning |

A refusal appears in the `query refused` log event and `queries_refused_total{reason}`. See [Find the queries to rewrite](/docs/operate/observability/#find-the-queries-to-rewrite).

## Connections

| Limit | Default | When exceeded |
| --- | --- | --- |
| Credentials not vouched for by the application server | — | - Connection refused: `Unauthorized` |
| A client built for a schema the database lacks | — | - Connection refused: `SchemaVersionNotSupported` |
| Message from a client | 16 MiB (`STREAMGRES_MAX_MESSAGE_BYTES`) | - Not accepted |
| Silence on a connection | 45 s (`STREAMGRES_CLIENT_TIMEOUT_MS`) | - Connection closed |
| A client group's state after its last connection | 1 min (`STREAMGRES_GROUP_TTL_MS`) | - The next connection starts a fresh sync |
| Missed messages kept per group | 256 KiB (`STREAMGRES_GROUP_LOG_BYTES`) | - A client further behind starts a fresh sync |
| A call to the application server | 30 s (`STREAMGRES_BACKEND_TIMEOUT_MS`) | - Reported as failed; not retried |

Identity is checked once, when a connection opens. There is no call yet to end a user's open connections.

## Schema changes

| Change | What happens |
| --- | --- |
| New table | - Followed while running |
| New column with a constant default | - Followed while running |
| Anything else | - The server stops with a message naming the change<br />- After a restart it serves the new schema |

See [Schema changes](/docs/server/schema-changes/).

## PostgreSQL

- **`wal_level = logical`**, with a free replication slot and WAL sender for the change feed and read snapshots.
- **Every served table needs a primary key.** Rows are identified by it; a table without one is left out, with a warning at startup.
- **No TLS to PostgreSQL** from the server yet.
- **A physical standby** as the source needs PostgreSQL 16 or later.

## Library

| Limit | Default | When exceeded |
| --- | --- | --- |
| Memory for kept rows | 256 MiB (`Config::max_memory`) | - Kept queries are dropped from memory to stay within it<br />- A dropped query loads again on its next read |
| A query kept after its last read | 5 min (`Config::default_ttl`) | - Dropped; the next read loads it again |
| Wait for the engine at startup | 30 s (`Config::start_timeout`) | - `start` returns; reads go to PostgreSQL until it is ready |
| Concurrent reads sent to PostgreSQL | 8, each waiting up to 1 s for a turn | - `Error::Busy` |
| One read sent to PostgreSQL | 10 s | - `Error::Origin` |

**Your own writes:** a read right after your service's own write may not include it until the change stream applies it. When a request must see its own write, read PostgreSQL directly.

| Error | Means |
| --- | --- |
| `Error::Unsupported` | - Streamgres can never answer this statement |
| `Error::Setup` | - The publication is missing or does not cover the schemas; the message has the SQL |
| `Error::NotReady` | - The statement could not be checked against the database yet |
| `Error::Busy`, `Error::Origin` | - A read sent to PostgreSQL could not run, or failed |
| `Error::Stopped` | - Streamgres could not start, or has stopped |
