---
title: Prepare PostgreSQL
description: What the Streamgres server needs from PostgreSQL, what it creates at startup, and which tables it serves.
---

## Requirements

- **`wal_level = logical`.**
- **Spare replication capacity.** Leave about eight free slots in `max_replication_slots` and `max_wal_senders`. Each server uses one slot for its change feed, `xyne_sync_slot_<uuid>`, plus short-lived `xyne_sync_snap_*` slots behind its read snapshots.
- **Spare connections.** Without PgBouncer, allow about `STREAMGRES_READ_CONNECTIONS` direct read connections, plus the feed and a few connections that mint snapshots. With PgBouncer, size PostgreSQL's budget for PgBouncer's server pool instead.
- **A role** with `REPLICATION` and `SELECT` on the served schemas.
- **A direct connection for replication.** `STREAMGRES_PG_DSN` connects directly to PostgreSQL for the change feed and snapshot minting. Replication never goes through the read pool.

## Where the feed can read from

The change feed writes nothing to the database it follows. Its position comes from commits and PostgreSQL keepalives. `STREAMGRES_PG_DSN` can point at:

- the primary;
- a logical replica;
- a physical standby on PostgreSQL 16 or later, the first version that can decode on a standby.

### Physical standbys

- A new read snapshot on a standby waits for the primary's next running-transactions record. A busy primary writes one every 15 seconds; `SELECT pg_log_standby_snapshot()` on the primary forces one. Until it arrives, reads keep using the current snapshot, which costs memory, not correctness.
- Set `hot_standby_feedback = on` on the standby, so the primary's vacuum does not cancel the snapshots.

## Pooling reads through PgBouncer

Ordinary SQL reads can use a separate endpoint: `STREAMGRES_READ_PG_DSN` may point at PgBouncer in transaction pooling mode. It defaults to `STREAMGRES_PG_DSN`.

- The PgBouncer database must reach **the same PostgreSQL database and server** as the direct connection: each read imports a snapshot minted over the direct connection.
- Each read runs in one `BEGIN` / `COMMIT` transaction, so the PgBouncer backend stays assigned through the snapshot import and the query.
- Keep the change feed and snapshot minting on the direct connection.
- `STREAMGRES_READ_CONNECTIONS` limits concurrent reads sent to PgBouncer; `STREAMGRES_READ_IDLE_CONNECTIONS` limits how many idle client connections to PgBouncer stay open. PgBouncer's own pool settings control the backends.

## Setup at startup

`STREAMGRES_MASTER_PG_DSN` connects to the writable primary. On first startup, Streamgres creates:

- the `<app>_<shard>` schema, with the `clients` and `mutations` tables used to confirm writes;
- the publication, if missing;
- the DDL functions and event triggers that follow schema changes.

The master role must be a PostgreSQL **superuser** to create the publication and event triggers.

**Existing objects are validated, never replaced.** A mismatch stops startup and says what to fix. That includes DDL functions installed by another Streamgres version: after an upgrade that changes them, run `server print-ddl-triggers` on the primary before the new version starts. That command prints the trigger SQL for the configured app, shard and publication, for installing or replacing it by hand.

### The publication

A missing publication is created `FOR TABLES IN SCHEMA` the `STREAMGRES_SCHEMAS` schemas, with `publish_via_partition_root = true`.

An existing publication may have any shape: `FOR ALL TABLES`, schemas, tables listed one by one, or a mix. Startup requires only that it:

- publishes inserts, updates, deletes and truncates;
- sets `publish_via_partition_root = true`;
- sends every column of a served table, with no row filter. A column list must name every column except generated ones.

Otherwise startup stops before changing anything. Setup adds `<app>_<shard>.clients` and `<app>_<shard>.mutations` to the publication when it lacks them.

Change an existing publication with `ALTER PUBLICATION`. The DDL triggers do not see `DROP` or `CREATE PUBLICATION`, so recreating it leaves the stored schema snapshot stale, and startup refuses until `server print-ddl-triggers` is run again.

## Replication slots

- **Each server process creates its own slot** at startup and drops it on `SIGTERM`. A restart needs nothing from the previous slot.
- **A slot left behind by a crash holds WAL.** Either:
  - set `STREAMGRES_SLOT_CLEANUP_AGE_MS`, so the next startup drops inactive `xyne_sync_slot_*` slots older than that age (PostgreSQL 17+, which records `inactive_since`); or
  - drop them by hand: `SELECT pg_drop_replication_slot('<slot name>');`
- Either way, set `max_slot_wal_keep_size` as a safety net.
- **A process whose slot disappears while it runs stops.** It never silently recreates the slot, which would skip the changes in between. The restarted process begins on a fresh slot and snapshot.

## Networking

- **Read snapshots sit on silent connections.** Each lives on a connection that must stay idle inside a transaction for its whole life, since any command would discard the snapshot. Keep the TCP keepalive idle time (`STREAMGRES_PG_KEEPALIVE_IDLE_MS`) below whatever drops silent connections on your network. The server turns off `idle_in_transaction_session_timeout` for its own sessions.
- **No TLS to PostgreSQL yet.** If your database requires TLS, connect through a local proxy such as the Cloud SQL proxy or a sidecar.

## Which tables are served

A table is served when it is in a `STREAMGRES_SCHEMAS` schema **and** the publication streams it.

| Table | Served? |
| --- | --- |
| In a served schema, streamed by the publication | Yes |
| Not streamed by the publication, including unlogged tables | No, with a startup warning: it would be read once and never updated |
| A partitioned table | Through its root; the partitions themselves are not served |
| No primary key, or a key column of a type the engine cannot key by | No, with a startup warning |
| Streamed with a row filter, or a column list that leaves a column out | **Startup stops**: its rows could not be kept up to date |

- Generated columns are left out with a warning; PostgreSQL does not send them in the change feed.
- Columns of types the engine does not interpret are carried as raw bytes.
- Large (TOASTed) values that an update did not touch are filled in from the row the server already holds, or the row is read again by key. `REPLICA IDENTITY FULL` is not needed.

### Table names

Clients name a table bare in `public` (`tickets`) and as `schema.table` elsewhere (`billing.invoices`). When a schema or table name contains `.` or `"`, both parts are double-quoted as in SQL: table `a.b` in `public` is `"public"."a.b"`.
