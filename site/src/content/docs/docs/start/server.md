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
- PostgreSQL with `wal_level = logical` and spare `max_replication_slots` / `max_wal_senders`: one slot for the change feed, plus up to three short-lived slots for read snapshots
- An application server exposing the query and mutate endpoints a Zero client uses

## 1. Prepare PostgreSQL

Set `STREAMGRES_MASTER_PG_DSN` to a writable PostgreSQL superuser connection. At startup, Streamgres creates or validates the mutation schema, publication and DDL trigger stack. It refuses to start if an existing object differs from the configured app ID, shard or publication.

## 2. Configure

```bash
git clone https://github.com/juspay/streamgres && cd streamgres
cp .env.example .env     # set STREAMGRES_PG_DSN, STREAMGRES_QUERY_URL, STREAMGRES_MUTATE_URL
```

Every `STREAMGRES_*` setting is documented in [`.env.example`](https://github.com/juspay/streamgres/blob/main/.env.example) and in [Deploy](/docs/operate/deploy/).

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

The server listens on `0.0.0.0:4848`. `GET /health` returns `200` once it is ready to serve queries. Point the client's `server` option at `http://<host>:4848/sync`.

## Next

- [Deploy](/docs/operate/deploy/): sizing, PostgreSQL roles and replicas, probes and routing
- [Observability](/docs/operate/observability/): metrics, logs and alerts
