---
title: Migrate from zero-cache
description: "Replace zero-cache with the Streamgres server: what stays the same, what to change, and how to switch with a fallback."
---

The Streamgres server speaks the Zero sync protocol, so a Zero app switches by pointing its client at Streamgres instead of zero-cache. The client, the application server and the mutators stay as they are.

## What stays the same

| Part | Change needed |
| --- | --- |
| `@rocicorp/zero` client | - None, on 1.9 (protocol v51)<br />- Only the `server` URL |
| Query endpoint | - Must return `userID`; see [step 3](#3-check-the-application-server) |
| Mutate endpoint and custom mutators | - None |
| Mutation tables | - Same `<app>_<shard>.clients` and `.mutations` |
| OpenTelemetry collector settings | - None: the same `OTEL_*` variables |

## 1. Check your queries

Streamgres refuses queries it cannot keep live, instead of running them another way. Before switching, check your app's queries against [Supported SQL](/docs/reference/queries/). Not supported yet:

- `LIKE` / `ILIKE`
- `NOT EXISTS`
- JSON operators
- Aggregates

A refused query fails on its own; the rest of the app keeps working. Running both servers side by side, as in [step 5](#5-switch-with-a-fallback), shows which queries are refused.

## 2. Map the configuration

Streamgres reads these zero-cache variables as they are:

| zero-cache | Streamgres |
| --- | --- |
| `ZERO_UPSTREAM_DB` | - `STREAMGRES_PG_DSN` |
| `ZERO_QUERY_URL` | - `STREAMGRES_QUERY_URL` |
| `ZERO_MUTATE_URL` | - `STREAMGRES_MUTATE_URL` |
| `ZERO_APP_ID` | - `STREAMGRES_APP_ID` |
| `ZERO_SHARD_NUM` | - `STREAMGRES_SHARD` |
| `ZERO_QUERY_FORWARD_COOKIES` | - `STREAMGRES_FORWARD_COOKIES` |

Add what zero-cache does not have:

| Variable | Why |
| --- | --- |
| `STREAMGRES_MASTER_PG_DSN` | - A superuser on the primary<br />- Creates or validates the publication and DDL triggers at startup |
| `STREAMGRES_BASE_PATH` | - The path clients connect under: `/zero` by default |
| `STREAMGRES_GROUP_TTL_MS=3600000` | - Clients back within an hour resume instead of re-downloading |

Every setting is in the [configuration reference](/docs/reference/configuration/).

## 3. Check the application server

Streamgres asks the query endpoint who each connection belongs to, before sending it anything. The endpoint must return the user's ID:

```ts
// Accepted: returns the userID
handleQueryRequest({ handler, schema, request, userID });

// Refused: every connection fails with Unauthorized
handleQueryRequest(handler, schema, request);
```

See [Your application server](/docs/build/app-server/) for what each endpoint must do.

## 4. Prepare PostgreSQL

- `wal_level = logical`, with spare replication slots and WAL senders.
- The publication must include the mutation tables, `<app>_<shard>.clients` and `.mutations`.

At startup Streamgres creates what is missing, and stops with a message if something existing does not match. See [Prepare PostgreSQL](/docs/operate/postgres/).

## 5. Switch with a fallback

Run Streamgres beside zero-cache before moving everyone:

1. Give Streamgres its own `STREAMGRES_BASE_PATH`, for example `/sync`, and route that path to it.
2. Build a client for the new path with a different local storage key, so the two do not overwrite each other's data in the browser.
3. Send part of your traffic to it, and watch `query refused` log events and the [alerts](/docs/operate/observability/#alerts).
4. When nothing is refused, point every client at Streamgres and retire zero-cache.

Clients that move between the two servers start a fresh sync.

## What works differently

| | zero-cache | Streamgres |
| --- | --- | --- |
| After a restart | - Clients resume | - Clients start a fresh sync, dropping unsent writes |
| Replicas | - Several | - One, with state in memory |
| Unsupported queries | - Run | - Refused by name |
| Inspector | - Supported | - Messages ignored |

The [Connect Zero clients](/docs/build/zero-clients/) page covers connections, reconnects and catch-up in detail.
