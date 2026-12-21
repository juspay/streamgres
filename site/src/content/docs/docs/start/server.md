---
title: Server quickstart
description: Run the Streamgres sync server against your PostgreSQL.
---

The server runs the engine against PostgreSQL and serves subscriptions over a WebSocket.

:::note
Today the server speaks the [Zero](/docs/integrations/zero/) client protocol, so clients connect with `@rocicorp/zero` and queries and writes go through your application server's query and mutate endpoints. Streamgres's own protocol and client are in design.
:::

## Requirements

- Rust **1.88+** (edition 2024), or Docker
- PostgreSQL with `wal_level = logical`, and about eight free `max_replication_slots` and `max_wal_senders`: one slot for the change feed, plus short-lived slots behind read snapshots. See [PostgreSQL setup](/docs/server/postgres/)
- An application server exposing the query and mutate endpoints a Zero client uses. See [The application server](/docs/server/app-server/)

## 1. Prepare PostgreSQL

Set `STREAMGRES_MASTER_PG_DSN` to a writable PostgreSQL superuser connection. At startup, Streamgres creates or validates the mutation schema, publication and DDL trigger stack. It refuses to start if an existing object differs from the configured app ID, shard or publication.

## 2. Configure

```bash
git clone https://github.com/juspay/streamgres && cd streamgres
cp .env.example .env
```

In `.env`, set the four required settings:

| Setting | Value |
| --- | --- |
| `STREAMGRES_PG_DSN` | A direct connection with `REPLICATION` and `SELECT` on the served schemas |
| `STREAMGRES_MASTER_PG_DSN` | The writable primary, as a superuser |
| `STREAMGRES_QUERY_URL` | Your application server's query endpoint |
| `STREAMGRES_MUTATE_URL` | Your application server's mutate endpoint |

Every other setting is in the [configuration reference](/docs/server/configuration/).

## 3. Run

With Cargo:

```bash
cargo run --release --bin server
```

Or with Docker:

```bash
docker build -f docker/server/Dockerfile -t streamgres .
docker run --env-file .env -p 4848:4848 streamgres
```

The server listens on `0.0.0.0:4848`. `GET /health` returns `503` while it starts and `200` once it is ready to serve queries.

Point the client's `server` option at the server and its base path: `http://<host>:4848/sync` with the `.env.example` settings. Without `STREAMGRES_BASE_PATH` set, the base path is `/zero`.

## Next

- [Zero clients](/docs/integrations/zero/): connecting a client
- [Deploy](/docs/operate/deploy/): sizing, probes, shutdown and routing
- [Observability](/docs/operate/observability/): metrics, logs and alerts
