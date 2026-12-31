# Architecture

How Streamgres keeps results up to date, for people changing the engine or
judging whether it fits. For the short version, see
[How it works](../README.md#how-it-works) in the README.

Every live query is an incrementally maintained view. A committed change is
routed to exactly the views it affects, at a cost that depends on how many
conditions the write matches, not on how many subscriptions exist.

## The engine

The engine has four parts:

1. **Routing index** (`src/ivm/index.rs`, `src/ivm/columns.rs`). Each filter is
   normalized to OR-of-ANDs. Every condition is filed in a per-column value
   index: equality maps, range maps, and set difference for `!=` / `NOT IN`.
   For a write, each column value is looked up once, which yields exactly the
   conditions it satisfies. Shared counters then fire the subscriptions whose
   conditions are all met.
2. **Shared frames** (`src/ivm/frames.rs`). Each table keeps one copy of every
   row any subscription holds, tagged with its holders. Deletes and rows that
   stop matching are found directly from those tags.
3. **Join tree** (`src/ivm/multi.rs`). A multi-table query is a tree of
   single-table subscriptions. A join is an `IN` condition over a shared set of
   join values, gaining or losing one member as rows come and go. Nothing is
   recomputed in proportion to the set's size.
4. **Runtime and storage** (`src/sync/`). The engine never reads storage
   itself. It asks for the rows it needs and keeps routing. The runtime runs
   those reads at a PostgreSQL snapshot no newer than the engine's position,
   and brings each result up to date with the writes delivered meanwhile.

Around the engine, the server (`src/client/`) runs as a pipeline of threads:

- the **change feed**, which decodes PostgreSQL's logical replication stream
- the **engine thread**, which routes
- a **read pool**, which queries PostgreSQL
- **group threads**, which keep each client's view and build the messages
- the **WebSocket server**, which handles connections

The engine never knows about clients. It emits one change per row and the list
of subscriptions it concerns, so delivering a change costs the engine the same
for one subscriber or ten thousand.

## What clients see

- An `UPDATE` reaches clients as one row upsert. A row leaving a result reaches
  them as one delete.
- Comparisons with `NULL` are false. `IS NULL` / `IS NOT NULL` are the null
  tests.
- `LEFT` keeps every parent row. `INNER` shows a parent only while a child
  matches, and a child only under a shown parent. `RIGHT` keeps every child
  row.
- Rows are identified by primary key. A large (TOASTed) value an update did
  not touch, which PostgreSQL sends as unchanged, is filled in from the row the
  server already holds, or the row is read again by key; no `REPLICA IDENTITY
  FULL` is needed.

## Consistency

The engine sits at one position in PostgreSQL's write-ahead log. Initial reads
use snapshots that are never ahead of it, and writes delivered while a read is
in flight are applied to its result before it lands. A client never sees a row
go backwards.

## Schema changes

New tables, and new columns with a constant default, are picked up while
running. Any other change to a served table stops the server with a message
naming the change. After a restart it serves the new schema.

## Known limits

- **No `LIKE` / `ILIKE`, `NOT EXISTS`, or JSON operators.** Such a query is
  refused with an error naming the reason; other queries on the connection
  are unaffected. A join on several columns (a compound `related` or
  `whereExists`) is supported; the child table needs an index on its join
  columns together, as a single-column join needs one on its column.
- **No history across server restarts.** A client that reconnects after
  missing changes starts a fresh sync, which drops its unsent mutations.
- **No projections.** Every subscription holds full rows.
- **The SQL parser accepts single-table queries only.** Multi-table queries
  come from the client protocol or are built in code.
- **Filters are not capped in size** after normalization, so a pathological
  `OR` of `AND`s can be large.
- **One engine thread.** It is the throughput limit per process. Sharding by
  table is future work.

## Driving the engine from Rust

This is the engine on `main`, without PostgreSQL. To cache queries in a Rust
service, use the [published crate](https://docs.rs/streamgres) instead.

```rust
use std::rc::Rc;
use streamgres::ivm::SingleTableIVM;
use streamgres::model::*;
use streamgres::parser::{parse_read, parse_write};
use streamgres::sync::{Local, MemoryStorage};

let catalog = Catalog::new(vec![DbTable::new("tickets", ["id"], vec![
    DbColumn::new("id", ValueType::Int),
    DbColumn::new("status", ValueType::String),
])]);
let storage = Rc::new(MemoryStorage::new());
let mut ivm = Local::new(SingleTableIVM::new(), storage.clone());

let query = parse_read("SELECT * FROM tickets WHERE status = 'OPEN'", &catalog).unwrap();
let (sub, initial) = ivm.register_query(query);

let write = parse_write("INSERT INTO tickets (id, status) VALUES (1, 'OPEN')", &catalog).unwrap();
storage.apply(&write);                          // commit first,
let deltas = ivm.incremental_update(&write);    // then route
```

`tests/pg_live.rs` shows the same engine running against PostgreSQL with the
streaming change feed.

## Source layout

```text
src/
  model/     values, schema, queries, rows and operations
  parser/    SQL parser for single-table reads and writes
  ivm/       the engine: routing index, frames, windows, join tree
  sync/      runtime, storage trait, in-memory store, PostgreSQL reads and change feed
  client/    the WebSocket server and Zero protocol, query planning, client groups
  bin/       server, bench and load binaries
tests/       scenario tests, live PostgreSQL tests, and a 283-query suite
             taken from a production application
scripts/     smoke, end-to-end and load scripts; CI helpers
docker/      the server image
docs/        deployment and observability guides
```
