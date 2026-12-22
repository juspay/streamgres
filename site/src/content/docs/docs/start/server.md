---
title: Sync server quickstart
description: "Run the Streamgres sync server against your PostgreSQL, and connect a client to it."
---

The sync server sits beside your PostgreSQL and keeps live queries up to date in browsers and apps, over a WebSocket.

:::note
Clients connect with [Zero](/docs/build/zero-clients/) (`@rocicorp/zero`) today. Queries and writes go through your own application server. Streamgres's own client is in design.
:::

## Requirements

- Rust **1.88+** (edition 2024), or Docker
- PostgreSQL with `wal_level = logical` and a few spare replication slots; see [Prepare PostgreSQL](/docs/operate/postgres/)
- An application server with a query endpoint and a mutate endpoint; see [Your application server](/docs/build/app-server/)

## 1. Prepare PostgreSQL

Set `STREAMGRES_MASTER_PG_DSN` to a writable PostgreSQL superuser connection. At startup, Streamgres creates what it needs there: a small schema, a publication and triggers that report schema changes. If something already there doesn't match your settings, it stops and says what to fix. See [Prepare PostgreSQL](/docs/operate/postgres/).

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

Every other setting is in the [configuration reference](/docs/reference/configuration/).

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

Point the Zero client's `server` option at the server and its base path. With the `.env.example` value `STREAMGRES_BASE_PATH=/sync`, use `http://<host>:4848/sync`; if unset, the base path defaults to `/zero`. See [Zero clients](/docs/build/zero-clients/) for the client setup.

## Next

- [Zero clients](/docs/build/zero-clients/): connecting a client
- [Deploy](/docs/operate/deploy/): run it in production
- [Supported SQL](/docs/reference/queries/): check that your queries work
