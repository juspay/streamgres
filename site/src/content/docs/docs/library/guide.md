---
title: Using the library
description: The Streamgres crate's modules, engines, drivers and storage, and how they fit together.
---

The Streamgres server is built from a library you can use directly: the same engine, the same drivers, and the same PostgreSQL change feed. Start with the [library quickstart](/docs/start/library/); this page explains the pieces it uses.

:::note
The crate is not yet published to crates.io. Depend on it from Git:

```toml
[dependencies]
streamgres = { git = "https://github.com/juspay/streamgres" }
```

It is version 0.1, so its API can change between commits. The reference documentation is generated from the code with `cargo doc --open`.
:::

## The modules

| Module | What it holds |
| --- | --- |
| `model` | Values, schema, queries, rows and operations: the vocabulary everything else speaks |
| `parser` | SQL text to queries: `parse_read` for reads, `parse_write` for writes, against a `Catalog` |
| `ivm` | The engines: `SingleTableIVM` and `MultiTableIVM`, and the `Delta`s they emit |
| `sync` | Running an engine against a source: storage, the runtime, the `Local` and `Service` drivers, and PostgreSQL in `sync::pg` |
| `client` | The WebSocket server and the Zero protocol, built on the pieces above |

## The SQL parser

`parse_read` and `parse_write` turn SQL text into queries, checked against a `Catalog` of tables and columns. The grammar is deliberately small:

```text
read      := SELECT * FROM table [WHERE filter]
             [ORDER BY column [ASC | DESC], …] [LIMIT n]
write     := INSERT INTO table (columns) VALUES (values)
           | UPDATE table SET column = value, … WHERE filter
           | DELETE FROM table WHERE filter
condition := column (= | != | <> | > | >= | < | <=) value
           | column [NOT] IN (values)
           | column IS [NOT] NULL
```

Each restriction is rejected with a clear error, never narrowed silently:

- **One table only.** `JOIN` is recognised and refused; build multi-table queries in code.
- **Writes address one row by primary key.** The `WHERE` of an `UPDATE` or `DELETE` must cover the whole primary key with `column = value` conditions.
- **`UPDATE` sets every non-key column**, and never a key column (that is a delete and an insert).
- **`INSERT` is one row** and gives every key column. Omitted columns behave like `NULL`.
- **Values are checked against the catalog** and coerced to each column's type; a `NULL` key is refused.
- A `SELECT` without `ORDER BY` is ordered by the first key column ascending.

These are limits of the parser, not of the engine. The server builds its queries from the client protocol, not from SQL text.

## Engines

An engine holds subscriptions and routes writes to them. Both implement the `Engine` trait.

| Engine | Queries |
| --- | --- |
| `ivm::SingleTableIVM` | One table: filters and `ORDER BY` / `LIMIT` windows. `parse_read` produces these |
| `ivm::MultiTableIVM` | A tree of single-table queries joined by edges: joins, `EXISTS`, per-parent limits. Built in code, as a `MultiTableReadQuery`; the parser does not take joins yet |

An engine never reads storage itself. When it needs rows (a new subscription's initial result, a window refill, the rows a join value now reaches) it records a `Fetch` and keeps routing. A driver runs the read and hands the result back.

## Drivers

A driver owns an engine and a storage, runs the reads the engine asks for, and lands each result at the engine's position in the write stream (see [Consistency](/docs/concepts/consistency/)).

### `Local`: synchronous

For storage that answers at once, such as the in-memory `MemoryStorage`. Every read is run inline before the call returns, so the API keeps a plain call-and-return shape. The test suites, the demo binary and the benchmarks use it.

| Method | What it does |
| --- | --- |
| `Local::new(engine, storage)` | Wraps an engine and an `Rc` of a storage |
| `register_query(query)` | Subscribes; returns the subscription's `SubId` and its initial rows as deltas |
| `incremental_update(&write)` | Routes one committed write; returns the deltas it causes |
| `unregister_query(sub)` | Removes a subscription; returns the rows only it held |
| `pump()` | Runs reads the engine asked for through a direct call on `engine_mut()`, and returns their deltas |

**Commit the write to storage first, then route it.** With `MemoryStorage`, that is `storage.apply(&write)` before `incremental_update(&write)`.

### `Service`: asynchronous

For real sources, where reads take time. One task owns the runtime: it takes commands (subscribe, unsubscribe) from a channel and committed transactions from the change feed, and runs every read as its own task while it keeps routing. It never waits on storage.

- Everything it reports arrives on one `Event` stream: deltas, which subscription a registration became, when a subscription's first rows have all arrived, when a read landed, and where the stream is after each transaction. A subscription is always named before anything about it arrives.
- `Service::with_sinks` serves several consumers. Each delta is cut down to the subscriptions a consumer owns; commits go to everyone.
- It is single-threaded by design: run it on a `tokio::task::LocalSet`.

The server's client layer drives the engine only through a `Service`.

## Storage

| Storage | Where rows come from |
| --- | --- |
| `sync::MemoryStorage` | In-process. Always at the stream's position, so reads never need bringing up to date |
| `sync::pg` (`PgStorage`) | PostgreSQL. Reads run on exported snapshots from rotating temporary replication slots, switched to a newer one only once the stream has passed it. The change feed streams from a permanent slot that positions every write |
| `sync::Sources` | Routes reads by table: tables listed in `STREAMGRES_MEMORY_TABLES` are mirrored in memory from the same feed, the rest read from PostgreSQL |

All of them implement the `Storage` trait. A read reports, with its rows, the WAL location its snapshot reflects. That location is how the runtime brings the read up to the engine's position before it lands.

## Deltas

Every change an engine emits is a `Delta`:

| Field | Meaning |
| --- | --- |
| `table` | The table the row belongs to |
| `op` | `Add` or `Delete`, each with the row's key and data. An update to a row still in the result arrives as an `Add` that replaces it |
| `audiences` | The subscriptions it applies to, grouped by query part. One delta serves every subscriber of a shared view |

`delta.targets()` expands the audiences into `(subscription, part)` pairs, for a consumer that wants them flat.

## Examples in the repository

| File | Shows |
| --- | --- |
| `src/main.rs` (`cargo run --bin streamgres`) | A scripted scenario: SQL in, routed operations and routing cost out |
| `tests/pg_live.rs` | The engine running against PostgreSQL with the streaming change feed |
| `tests/service_events.rs` | The `Service` driver and its event stream |
| `tests/multi_table_scenarios.rs` | Building and maintaining multi-table queries |
