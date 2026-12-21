---
title: Deploy
description: "Run the Streamgres server in production: the image, sizing, probes, shutdown, routing and limits."
---

## What you need

- **PostgreSQL** with `wal_level = logical`: a primary, a logical replica, or a physical standby on PostgreSQL 16+. See [PostgreSQL setup](/docs/server/postgres/).
- **An application server** with a query endpoint and a mutate endpoint. See [The application server](/docs/server/app-server/).
- **A host or container** with about 2 cores and 4 GiB of memory to start.

## The image

```bash
docker build -f docker/server/Dockerfile -t streamgres .
```

The image runs on Google's distroless `cc-debian13`, built on `rust:1.89-trixie`, with both base images pinned by digest. The runtime has no shell, no package manager and no coreutils:

- one binary, `/app/server`, run as the unprivileged user `nonroot` (uid 65532);
- listens on port 4848 and writes JSON log lines to stderr;
- no Docker `HEALTHCHECK`, since there is no curl to run one: probe `/healthz` and `/readyz` over HTTP from the platform instead;
- needs no file system, except an optional writable directory for `STREAMGRES_PLAN_FILE`, and a writable `/tmp` for heap profiles when Pyroscope is on and the root file system is read-only.

The repository's `docker-publish.yml` workflow publishes the image to the GitHub Container Registry as `ghcr.io/<owner>/streamgres`, tagged with the branch name and the short commit SHA.

## Sizing

| | Starting point |
| --- | --- |
| CPU | 2 cores requested; limit 4, or none |
| Memory | 4 GiB requested, 8 GiB limit |
| Replicas | 1 |

- **CPU.** The engine runs on one thread that should never wait for a core. Load comes in bursts: after a restart, every client downloads its data again at once. A CPU limit that throttles shows up directly as latency, so set it generously or not at all. In tests, 300 connections each holding 12 queries and opening a new one every 0.75 s used about 0.6 of a core on average.
- **Memory** grows with the rows clients hold: about 2 KB per row. Clients holding the same row share one copy. A client group's rows are kept for `STREAMGRES_GROUP_TTL_MS` after its last connection closes, so memory tracks the clients seen within that window, not only those connected now.
- **One replica.** State lives in memory, and every tab of one client group has to reach the same instance, which nothing routes for yet. Run a single replica and replace it on deploys rather than rolling (in Kubernetes, `strategy: Recreate`).
- **Restarts are safe but cost a full sync.** Clients reconnect, are told to start over, and download their data again. Deploy at quiet times.

## Ports, probes and shutdown

- **One port, 4848.** It serves the WebSocket at `<base path>/sync/v51/connect` and the health probes. With `STREAMGRES_ENABLE_ADMIN_ENDPOINTS=true` it also serves `/stats` and `/metrics`; they carry no authentication, so enable them only on a trusted network, or push metrics over OTLP instead.
- **Health.** `GET /health`, `/healthz` and `/readyz`, at the root and under the base path, return `503` until the server is ready: the change feed has passed the first read snapshot, and the warm start, if configured, has run. Then they return `200`. Use them for readiness and liveness, and allow 60 seconds for startup.
- **Shutdown.** On `SIGTERM` the server closes client connections spread over three seconds, so clients don't all reconnect at once, then stops the feed and drops its slot. All timed phases fit in 25 seconds: give it a grace period of 30 seconds or more (in Kubernetes, `terminationGracePeriodSeconds`).

### The proxy in front

- It must pass WebSocket upgrades.
- It must pass the `Sec-WebSocket-Protocol` header, which carries the client's first message and can be several kilobytes. Allow 128 KB of request headers.
- It should not close idle WebSockets in under 60 seconds.

## Routing traffic

Clients connect to `<scheme>://<host><base path>`.

- **One sync server per path.** Route the base path to the server's port 4848. Servers don't share state, so a client that moves to another server starts a fresh sync on its own.
- **Two servers side by side**, to test a new deployment: give each its own `STREAMGRES_BASE_PATH` and route each path to its server. Build the client for the second path with a different local storage key, so the two don't overwrite each other's data in the browser.

## Monitoring

Metrics are pushed over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set, and served at `GET /metrics` in Prometheus format when the admin endpoints are on. Logs are JSON lines on stderr. [Observability](/docs/operate/observability/) lists every metric, log event and alert rule. Alerts to start with:

| What | Rule |
| --- | --- |
| A query is close to the row limit | `xyne_sync_read_rows_max / xyne_sync_read_row_limit >= 0.8` |
| A query was refused | `increase(xyne_sync_queries_refused_total[5m]) > 0` |
| The engine thread is nearly saturated | `rate(xyne_sync_engine_busy_seconds_total[5m]) > 0.7` |
| Changes reach clients late | p99 of `xyne_sync_end_to_end_seconds` above 0.5 s |
| The feed is behind or silent | p99 of `xyne_sync_feed_lag_seconds` above 5 s, or `xyne_sync_feed_heartbeat_age_seconds > 90` |
| Reads are timing out | `increase(xyne_sync_queries_refused_total{reason="read_timeout"}[5m]) > 0` |
| Memory | `xyne_sync_process_rss_bytes` above 75% of the container's limit |
| Clients built for a different schema | `increase(xyne_sync_connections_total{event="refused"}[5m]) > 0` |

Metric names carry the `STREAMGRES_METRICS_PREFIX` prefix, `xyne_sync` by default.

**Dead connections.** The server recovers a dead feed connection by itself: after 10 seconds of silence it asks PostgreSQL whether its slot is still held, and reopens it if not. PostgreSQL notices a dead peer after `wal_sender_timeout` (60 seconds by default; keep it set). On a standby whose primary writes nothing at all, the heartbeat age grows even though nothing is wrong.

## Known limits

- **Unsupported queries are refused, not run:** `LIKE` / `ILIKE`, `NOT EXISTS`, and any read over `STREAMGRES_ROW_LIMIT`. Each is refused by name in the `query refused` log event. The client sees that one query fail; the rest of the app is unaffected.
- **No history across restarts.** A client that reconnects after a restart starts a fresh sync, which drops its unsent writes.
- **One replica**, with state in memory.
- **No TLS to PostgreSQL.**
