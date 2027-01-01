# Streamgres

**Cache your queries. Forget invalidation.**

[![Crates.io](https://img.shields.io/crates/v/streamgres.svg)](https://crates.io/crates/streamgres)
[![Documentation](https://docs.rs/streamgres/badge.svg)](https://docs.rs/streamgres)
[![Apache-2.0 licensed](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/juspay/streamgres/blob/streamlib/LICENSE)

Streamgres is a query cache for PostgreSQL that keeps its results correct on its
own. Each query you read through it is kept in memory as a live result.
Streamgres follows Postgres's change feed and applies every committed write to
the results it affects, so repeat reads are served from memory and there is no
invalidation code to write.

It is:

* **Consistent**: every answer is a state memory held exactly, caught up with
  Postgres, and a query's answers never go back in time. When memory cannot
  answer, the read waits briefly and then fails; it goes to Postgres only if you
  allow it with `Config::fallback_to_postgres(true)`.

* **Efficient**: a write is routed only to the queries it matches, however many
  queries are kept. No query is ever re-run.

* **Live**: `on_change` streams only the rows that entered, changed or left a
  query's result, each with the commit it is current as of.

* **Drop-in**: you read with plain SQL or a Diesel query. Streamgres brings its
  own connection pool and runtime.

## Example

Add Streamgres and Tokio to your `Cargo.toml`:

```toml
[dependencies]
streamgres = "0.2"
tokio = { version = "1", features = ["full"] }
```

Then, in your `main.rs`:

```rust
use streamgres::{Config, Sql, Streamgres};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sg = Streamgres::start(Config::new("postgres://app@localhost/app")).await?;

    // The first read waits for the query to load; every read comes from memory.
    let rows = sg
        .load_live(Sql::new("SELECT id, status FROM tickets WHERE org_id = $1").bind(7i64))
        .await?;

    for row in rows.iter() {
        // Cells come in Postgres's binary format; `None` is NULL.
        let id = i64::from_be_bytes(row.bytes(0).unwrap().try_into()?);
        let status = std::str::from_utf8(row.bytes(1).unwrap())?;
        println!("{id}: {status}");
    }

    sg.shutdown().await;
    Ok(())
}
```

## Setting up PostgreSQL

Streamgres reads Postgres's logical replication stream. An administrator
prepares the database once:

```sql
-- In postgresql.conf, set wal_level = logical and restart.
CREATE ROLE app LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO app;
CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA public;
```

Streamgres creates nothing else in the database except its own replication
slot, which it drops on shutdown.

## Usage

### Diesel

Enable the `diesel` feature and call `load_live` where you would call `load`:

```rust
use streamgres::diesel::LoadLive;

let tickets: Vec<Ticket> = tickets::table
    .filter(tickets::org_id.eq(7))
    .select(Ticket::as_select())
    .load_live(&sg)
    .await?;
```

It takes no connection: Streamgres reads with its own pool. Writes, and reads
inside a transaction, stay on your own connection.

### Watching a query

`on_change` keeps a query current and sends you only what changed: the rows
once as a snapshot, then one event per change with the rows that entered,
changed or left the result, each with the commit it is current as of.

```rust
use streamgres::Change;

let mut changes = sg
    .on_change(Sql::new("SELECT id, status FROM tickets WHERE org_id = $1").bind(7i64))
    .name("org 7 tickets")
    .await?;

while let Some(event) = changes.next().await {
    for change in event? {
        match change {
            Change::Entered { key, row, .. } => { /* a row joined the result */ }
            Change::Changed { key, old, new, .. } => { /* a row in it changed */ }
            Change::Left { key, old, .. } => { /* a row left it */ }
        }
    }
}
```

An event describes how the query's result moved, not what was written to
Postgres. Build on it with that in mind:

* **Set state by key; don't count events.** Each row carries a `Key`, built
  from the primary keys of the query's tables and stable enough to store. A
  subscriber that falls behind gets one event with the net change per key
  since its last, never a queue. Applying events by key therefore always lands
  on the current result, however many commits an event covers.

* **`Left` means it left the result, not that it was deleted.** A ticket that
  closes leaves a query for open tickets just as a deleted one does.

* **Events only go forward.** Each event continues from the one before, at a
  commit `Position`. After the engine restarts, the next event is the
  difference from the last one sent, marked `Cause::Resync`. If several
  replicas each act on events, skip a change whose `at` is not newer than the
  last one you applied for its key.

* **No fallback to Postgres.** Postgres can say what a query returns now, but
  not what changed, so a watch waits up to `read_wait` for its rows to load and
  otherwise fails with `Error::NotReady`.

Dropping the stream ends the subscription.

With the `diesel` feature, the same `LoadLive` trait gives Diesel queries
`on_change`, reading each row as your type. `spawn` runs a handler on every
event on Streamgres's runtime, one at a time and in order, until it returns
`Flow::Stop`, you call `Listener::stop`, or Streamgres shuts down. A handler
that returns `Err` is logged under its name and goes on with the next event:

```rust
use streamgres::Flow;
use streamgres::diesel::LoadLive;

let listener = tickets::table
    .filter(tickets::priority.ge(3))
    .select(Ticket::as_select())
    .on_change::<Ticket>(&sg)
    .name("urgent tickets")
    .spawn(|event| async move {
        for change in event {
            println!("{change:?}");
        }
        Ok::<_, std::convert::Infallible>(Flow::Continue)
    })
    .await?;
```

A watched query is neither expired nor evicted while it has subscribers, and
`sg.status().watches` lists each one with its subscriptions, by the name given
with `.name()`, and how far behind they are.

### Synchronous code

Every call that you can `.await` also has `.wait()`, which blocks the current
thread. No Tokio runtime is needed:

```rust
let sg = Streamgres::start(Config::new(database_url)).wait()?;
let rows = sg.load_live(Sql::new("SELECT * FROM tickets")).wait()?;
```

### How long a query is kept

A query stays in memory while it is being read, and is dropped once it goes
unread for its ttl:

```rust
use std::time::Duration;
use streamgres::Ttl;

sg.load_live(sql.clone()).ttl(Duration::from_secs(60)).await?;
sg.load_live(sql).ttl(Ttl::Forever).await?;
```

When memory is full, the least recently read queries are dropped first.

### Seeing who answered a read

`with_trace` returns the rows together with a trace of the read:

```rust
let (rows, trace) = sg.load_live(sql).with_trace().await;

// Memory, or Postgres with the reason memory could not answer.
println!("{:?} {:?} in {:?}", trace.served, trace.reason, trace.took);
```

### Health

`status` reports the engine's state without any I/O:

```rust
let status = sg.status();
println!("running: {}, lag: {:?}, queries: {}", status.running, status.lag, status.queries);
```

Streamgres logs through the [`log`](https://docs.rs/log) crate, so your logger
decides what is kept; its lines are under the `streamgres` target.

### Configuration

```rust
use std::time::Duration;

let config = Config::new(database_url)
    .schemas(["public", "billing"])          // default: ["public"]
    .max_connections(8)                      // default: 8
    .max_memory(256 * 1024 * 1024)           // default: 256 MiB
    .default_ttl(Duration::from_secs(300))   // default: 5 minutes
    .read_wait(Duration::from_secs(5))       // default: 5 seconds
    .max_lag(Duration::from_secs(2))         // default: 2 seconds
    .start_timeout(Duration::from_secs(30)); // default: 30 seconds
```

## What can be served from memory

Streamgres serves a query from memory when it can match Postgres's answer
exactly: filters, `ORDER BY`, `LIMIT`/`OFFSET`, `COUNT(*)`, and `INNER`, `LEFT`
and `RIGHT` joins on equality keys, over integer, boolean, text, UUID, enum,
float, `numeric`, date and time, and JSON columns.

Before a join is kept, Streamgres sizes each side with Postgres's estimates and
lets the smaller side drive, so a join filtered on its joined table reads only the
rows it needs. A join that would hold more than 100,000 rows of one table returns
`Error::Unavailable`, naming the tables.

A query it can never serve, such as one using `GROUP BY` or a function, returns
`Error::Unsupported` instead of silently going to Postgres. A read also does not
see your own write until the change feed has applied it. The full details are in
the [documentation](https://docs.rs/streamgres).

## Feature flags

* `diesel`: `load_live` and `on_change` on Diesel queries. Pins Diesel to `=2.3.14`.

## Supported Rust Versions

Streamgres requires Rust 1.88 or newer.

## License

This project is licensed under the [Apache License, Version 2.0](https://github.com/juspay/streamgres/blob/streamlib/LICENSE).

### Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in Streamgres by you shall be licensed as Apache-2.0, without any
additional terms or conditions.
