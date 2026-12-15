# How Streamgres works

This is for someone changing the library. How to use it is in the README and on docs.rs; why each choice was made is in [decisions.md](decisions.md).

## The idea

Every query read through Streamgres becomes a live result in memory. Postgres's change feed brings every committed write, the write is routed to the results it matches, and each result is patched by the rows that enter or leave it. No query is run again; this is incremental view maintenance.

## A read

1. `Streamgres::load_live` parses the SQL and its binds into the engine's query, a tree of single-table queries joined on equality keys (`parser`, cached by `cache::parse`).
2. If memory holds the query, ready and fresh, the rows of each table are joined, ordered, cut to the window and encoded as Postgres sends them (`compose`, `cache::rows`). The answer is kept per statement until the query's rows change.
3. If memory does not hold it, the read registers the query with the engine and waits up to `read_wait` for it to load. Past that the read fails with `Error::NotReady`, or goes to Postgres only when `fallback_to_postgres` is on.
4. On the engine thread a join is planned first (`sync::plan`): each side is sized with Postgres's estimates and the smaller side drives, so no table is read whole past the row limit.
5. The engine registers the query and asks for the rows it does not hold (`ivm`). The runtime reads them from Postgres on an exported snapshot and brings them up to the feed's position before they land (`sync::runtime`, `sync::pg`).
6. Once every part of the query has landed, the engine says the query is hydrated and memory answers it.

## A write

1. The feed thread holds the replication connection and decodes `pgoutput` into one transaction per commit (`sync::pg`).
2. The engine thread routes each write through a condition index to the queries it can match, and only those (`ivm::index`).
3. Each matched query gains, loses or changes rows; a window that loses a row refills from rows it already holds, or reads more.
4. The changes go to the cache as one event per transaction, which applies them to the held rows and moves its position.

## Threads

- The application's threads read, holding the cache's lock briefly; a read never runs engine work itself.
- The supervisor thread runs the engine on a single-threaded runtime: the planning stage, the service, and the runtime that owns the engine. It restarts the engine after a failure or a schema change and registers every kept query again.
- The feed thread decodes the change feed.
- A small runtime of its own runs storage reads, the pool and the freshness sampler.
- The reaper thread frees dropped rows, so a large release costs the engine only its bookkeeping.

## What always holds

- An answer is a state memory held exactly: never rows a read is still filling. A query settling after a change answers with its last exact rows.
- A query's answers never go back in time.
- A storage read is never ahead of the feed: it is positioned at its snapshot, and the runtime applies the writes after that position before its rows land.
- Memory answers only while it is within `max_lag` of where Postgres was a moment ago, sampled apart from the feed.
- A write costs the queries it matches, not the number of queries kept.

## Modules

| Module | What it holds |
|---|---|
| `cache` | The public API, the held entries and their budgets, how a read waits, and the supervisor that runs the engine. |
| `compose` | Joining, ordering and windowing a query's held rows into one answer. |
| `parser` | SQL and binds into the engine's query, and what a statement returns. |
| `model` | Values, rows, tables, queries and positions: what every other module speaks. |
| `ivm` | The engine: registration, the condition index, windows, joins and the deltas they produce. |
| `sync` | Running the engine against Postgres: storage reads, the runtime that lands them against the feed, the service, and join planning. |
| `sync::pg` | Postgres itself: the pool, snapshots, the change feed, estimates and the catalog. |
| `diesel` | `load_live` on Diesel queries, behind the `diesel` feature. |
