---
title: Configuration
description: Every environment variable the Streamgres server reads, with its default.
---

The server is configured entirely by environment variables. A `.env` file in the working directory is read first; variables already set in the environment take precedence. [`.env.example`](https://github.com/juspay/streamgres/blob/main/.env.example) has a commented copy of each.

Every `STREAMGRES_*` variable also accepts its older `STREAMGRES_SYNC_*` and `XYNE_SYNC_*` spellings. A `STREAMGRES_*` value wins when both are set. An empty value counts as unset.

## Required

| Variable | Meaning |
| --- | --- |
| `STREAMGRES_PG_DSN` | Direct PostgreSQL connection for the catalog, the change feed and minting read snapshots. Also read as `ZERO_UPSTREAM_DB` |
| `STREAMGRES_MASTER_PG_DSN` | The writable primary, used for [setup at startup](/docs/operate/postgres/#setup-at-startup) |
| `STREAMGRES_QUERY_URL` | The application server's query endpoint. Also read as `ZERO_QUERY_URL` |
| `STREAMGRES_MUTATE_URL` | The application server's mutate endpoint. Also read as `ZERO_MUTATE_URL` |

## Identity and routing

Set these explicitly in production, so a deployment does not depend on the defaults.

| Variable | Default | Meaning |
| --- | --- | --- |
| `STREAMGRES_ADDR` | `0.0.0.0:4848` | Listen address |
| `STREAMGRES_BASE_PATH` | `/zero` | Path prefix clients connect under. The client's server URL ends in it; the connect route is `<base path>/sync/v51/connect` |
| `STREAMGRES_APP_ID` | `zero` | Lowercase letters, digits and `_`. With the shard, names the `<app>_<shard>` schema of the mutation tables, the DDL trigger and its message prefix. Also read as `ZERO_APP_ID` |
| `STREAMGRES_SHARD` | `0` | Shard number. Also read as `ZERO_SHARD_NUM` |
| `STREAMGRES_SCHEMAS` | `public,<app>_<shard>` | Comma-separated schemas whose published tables are served |
| `STREAMGRES_PUBLICATION` | `xyne_sync_pub` | The publication the change feed streams |

## Database

| Variable | Default | Meaning |
| --- | --- | --- |
| `STREAMGRES_READ_PG_DSN` | `STREAMGRES_PG_DSN` | Separate endpoint for SQL reads, such as PgBouncer in transaction pooling mode. Must reach the same database and server |
| `STREAMGRES_READ_CONNECTIONS` | `16` | Most storage reads holding a connection at once; the rest queue |
| `STREAMGRES_READ_IDLE_CONNECTIONS` | `16` | Read connections kept idle for reuse; `0` closes each after use |
| `STREAMGRES_READ_TIMEOUT_MS` | `10000` | Longest one read may take, connecting included. PostgreSQL cancels it, and the query that needed it is refused by name. `0` sets no limit |
| `STREAMGRES_READ_THREADS` | `2` | Threads that run storage reads, their SQL and row decoding |
| `STREAMGRES_ROW_LIMIT` | `100000` | Most rows read into memory at once, for the planner and storage alike. See [refused queries](/docs/reference/queries/#when-a-query-is-refused). Also read as `STREAMGRES_READ_ROW_LIMIT` and `STREAMGRES_JOIN_LIMIT` |
| `STREAMGRES_SNAPSHOT_ROTATION_MS` | `1000` | How often a fresh read snapshot is minted |
| `STREAMGRES_SLOT_CLEANUP_AGE_MS` | `0` (off) | At startup, drop inactive feed slots of ended processes older than this. Needs PostgreSQL 17+ |
| `STREAMGRES_PG_KEEPALIVE_IDLE_MS` | `30000` | TCP keepalive: silence before the first probe. `0` turns probing off |
| `STREAMGRES_PG_KEEPALIVE_INTERVAL_MS` | `10000` | Time between unanswered probes |
| `STREAMGRES_PG_KEEPALIVE_RETRIES` | `3` | Unanswered probes before the connection is given up |
| `STREAMGRES_MEMORY_TABLES` | unset | Comma-separated tables mirrored in memory instead of read from PostgreSQL |

## Planning and caches

| Variable | Default | Meaning |
| --- | --- | --- |
| `STREAMGRES_JOIN_PREFERRED_SIDE` | `parent` | Which side drives an inner join when both plans hold the same rows: `parent` or `child` |
| `STREAMGRES_PLAN_TTL_MS` | `600000` | How long a query tree's plan, or refusal, is remembered |
| `STREAMGRES_PLAN_CACHE` | `10000` | How many plans are remembered, least recently used out |
| `STREAMGRES_ESTIMATE_TTL_MS` | `86400000` | How long the planner's estimates are remembered. `0` keeps none |
| `STREAMGRES_ESTIMATE_CACHE` | `300000` | How many estimates are remembered |
| `STREAMGRES_TRANSFORM_TTL_MS` | `60000` | How long a query's AST from the application server is kept per identity. `0` keeps none |
| `STREAMGRES_TRANSFORM_CACHE` | `20000` | How many ASTs are kept |
| `STREAMGRES_PLAN_FILE` | unset | File the query shapes seen are saved to (every minute and on shutdown) and planned again from at startup. Needs a writable path |
| `STREAMGRES_WARM_START_MS` | `20000` | Most time spent re-planning saved shapes before the server reports ready |

## Application server

| Variable | Default | Meaning |
| --- | --- | --- |
| `STREAMGRES_FORWARD_COOKIES` | `true` | Forward the connection's cookies to the application server. `false` or `0` turns it off. Also read as `ZERO_QUERY_FORWARD_COOKIES` |
| `STREAMGRES_BACKEND_TIMEOUT_MS` | `30000` | Longest a call to the application server may take. A call that timed out is not made again. `0` sets no limit |

## Clients and connections

| Variable | Default | Meaning |
| --- | --- | --- |
| `STREAMGRES_GROUP_THREADS` | `1` | Threads that keep client groups' views and build their messages |
| `STREAMGRES_GROUP_TTL_MS` | `60000` | How long a client group's state outlives its last connection. A client back within it is caught up instead of starting over |
| `STREAMGRES_GROUP_LOG_BYTES` | `262144` | Recent messages kept per client group, so a client that fell behind is sent what it missed. `0` keeps none |
| `STREAMGRES_PING_INTERVAL_MS` | `30000` | How often a WebSocket ping frame goes out |
| `STREAMGRES_CLIENT_TIMEOUT_MS` | `45000` | A connection silent this long is closed |
| `STREAMGRES_PONG_INTERVAL_MS` | `3000` | When nothing has gone to a client for this long, a `pong` goes out anyway |
| `STREAMGRES_MAX_MESSAGE_BYTES` | `16777216` | Largest message accepted from a client |
| `STREAMGRES_BYTES_PER_PART` | `768000` | Bytes of serialized row changes per message part |

## Logs, metrics and profiling

| Variable | Default | Meaning |
| --- | --- | --- |
| `STREAMGRES_LOG` | `info` | `error`, `warn`, `info` or `debug`. `debug` costs throughput |
| `STREAMGRES_LOG_FORMAT` | `text` | `text` or `json`. The container image sets `json` |
| `STREAMGRES_SLOW_QUERY_MS` | `1000` | Queries and pushes slower than this are logged at `warn` |
| `STREAMGRES_METRICS_INTERVAL_MS` | `10000` | How often process metrics are sampled. `0` turns sampling off |
| `STREAMGRES_METRICS_PREFIX` | `xyne_sync` | Prefix of exported metric names; set `streamgres` for `streamgres_*` names |
| `STREAMGRES_ENABLE_ADMIN_ENDPOINTS` | `false` | Serve `/stats` and `/metrics` on the public port. They carry no authentication; enable only where the port is trusted |
| `OTEL_EXPORTER_OTLP_ENDPOINT` and other `OTEL_*` | unset | Push metrics, and optionally logs, over OTLP. See [Observability](/docs/operate/observability/) |
| `STREAMGRES_PYROSCOPE_URL` and other `STREAMGRES_PYROSCOPE_*` | unset | Push continuous CPU and heap profiles to Pyroscope |

## Recommended for production

| Variable | Suggested | Why |
| --- | --- | --- |
| `STREAMGRES_GROUP_TTL_MS` | `3600000` | Clients back within an hour resume instead of downloading everything again |
| `STREAMGRES_GROUP_THREADS` | `2` | Spreads fan-out over more cores |
| `STREAMGRES_READ_THREADS` | `4` | More reads decoded in parallel |
| `STREAMGRES_READ_CONNECTIONS` | `32` | More concurrent reads |
| `STREAMGRES_ROW_LIMIT` | sized to your data | Larger reads are refused and named in logs and metrics |
| `STREAMGRES_PLAN_FILE` | `/var/lib/streamgres/plans.json` | The first clients after a restart are fast |
| `STREAMGRES_LOG_FORMAT` | `json` | Already set in the image |
