# Streamgres library: implementation decisions

The library is one call, `load_live`, on SQL and, with the `diesel` feature, on a Diesel query. This file records how that call behaves, what is set in `Config`, how queries are kept and evicted, which connections it uses, what the engine answers exactly, and how a read is traced. Each decision says what it is, why, and what it costs. The questions still open are listed at the end.

## 1. Shape

| Piece | Where | Visibility |
|---|---|---|
| `Config`, `Streamgres`, `Sql`, `Param`, `LoadLive`, `WithTrace`, `Op`, `Rows`, `Row`, `Column`, `Ttl`, `Error`, `SessionError`, `Status` | `src/cache/api.rs`, `config.rs`, `rows.rs`, `metrics.rs`, `src/sync/pg/connections.rs` | Public, at the crate root (`streamgres::…`); the `cache` module is private |
| `Trace`, `Served` | `src/cache/inspect.rs` | Public |
| `Sql::bind_raw`, `LoadLive::called_at`, `Streamgres::type_oids`, `Streamgres::refresh_types`, `Rows::raw`, `Row::cells`, `block_on` | `src/cache/api.rs`, `rows.rs` | `pub(crate)`: for the Diesel adapter |
| Streamgres's own pool and connections: `Session`, `Lease`, `OwnPool` | `src/sync/pg/connections.rs` | Private to the library API |
| The query cache: kept queries, ttl, budgets, reuse, admission, encoding | `src/cache.rs`, `src/cache/state.rs`, `rows.rs`, `parse.rs`, `local.rs`, `reader.rs` | Private |
| Result composition: joins, post-filters, ordering, projection, paging | `src/compose.rs` | Private |
| The seam to the engine: `trait Engine`, `Instance`, the supervisor | `src/cache/engine.rs` | `pub(crate)` |
| The Postgres engine behind the seam: start, feed, slot, sampling, origin reads | `src/sync/embed.rs` (`PgEngine`) | Private |
| Diesel adapter: `q.load_live(&sg)` (`.await` it, or `.wait()`), `.with_trace()` | `src/diesel.rs`, `src/diesel/row.rs` | Public as `streamgres::diesel`, behind the `diesel` feature |
| Ticket desk: a small showcase of the whole API | `demo` | Example |

- The cache reaches the engine only through `trait Engine`. It imports nothing from the engine's threads, feed or storage.
- The cache uses two pure Postgres helpers: the binary codec (`sync::pg::binary`, for encoding rows) and SQL quoting (`sync::pg::sql`, for the reader check).
- `compose` has no cache, Postgres or client dependency. It uses the engine's values, query plan and comparison rules, and takes its budgets from the caller. A future client can reuse it without copying the join algorithm. There is no public composer trait.
- The adapter uses the public API plus the crate-private items above. Rows reach it as Postgres binary bytes, and Diesel's own `FromSql` decodes them.
- The `diesel` feature pins Diesel exactly (`=2.3.14`), because a cached row implements Diesel's third-party backend interface, which Diesel may change in any release. An application that turns it on uses that Diesel version.
- `trait Engine` is private. It is not the public `Storage` / `Replication` / `Client` traits planned for the engine refactor, and does not commit to their shape.

## 2. The call

```rust
let sg = Streamgres::start(Config::new(database_url).schemas(["public"])).await?;

let rows: Rows = sg
    .load_live(Sql::new("SELECT … WHERE merchant_id = $1").bind(mid))
    .ttl(Ttl::Forever)
    .await?;

let cfg: Vec<MerchantConfig> = merchant_config::table
    .filter(merchant_config::merchant_id.eq(mid))
    .select(MerchantConfig::as_select())
    .load_live(&sg)
    .ttl(Duration::from_secs(300))
    .await?;
```

Synchronous Diesel code makes the same call and ends it with `.wait()` instead of `.await`. There is one trait and one `Config`; the caller picks how to wait at each call:

```rust
let sg = Streamgres::start(Config::new(database_url)).wait()?;

let cfg: Vec<MerchantConfig> = merchant_config::table
    .filter(merchant_config::merchant_id.eq(mid))
    .select(MerchantConfig::as_select())
    .load_live(&sg)
    .ttl(Duration::from_secs(300))
    .wait()?;
```

| Async | Blocking |
|---|---|
| `.load_live(&sg).await` | `.load_live(&sg).wait()` |
| `.load_live(&sg).ttl(ttl).await` | `.load_live(&sg).ttl(ttl).wait()` |
| `.load_live(&sg).with_trace().await` | `.load_live(&sg).with_trace().wait()` |
| `Streamgres::start(config).await`, `shutdown().await` | `Streamgres::start(config).wait()`, `shutdown().wait()` |

- `.wait()` runs the same future as `.await`, parking the calling thread until Streamgres's runtime wakes it. On a multi-thread Tokio worker it moves the worker's other tasks off first (`block_in_place`).
- Every I/O runs on Streamgres's own runtime, so waiting never needs the caller's runtime and cannot deadlock it, a current-thread runtime included.
- Core reads have the same pair: await `sg.load_live(sql)`, or call `.wait()` on it.

| Case | What happens |
|---|---|
| The query is kept and its rows are ready | Answered from memory: no I/O, no thread hop. |
| The query is not kept | Registered with the engine; this read waits for it to load (up to `read_wait`, then `Error::NotReady`). |
| The query is still loading | The read waits for it, as above. |
| The query is settling after a change | Answered from memory with its rows as they last were exact (section 7). |
| The statement cannot be answered from memory against the current catalog: SQL Streamgres does not parse, an unknown table or column, a column it does not hold exactly, a table the reader check excludes | `Error::Unsupported(reason)`; nothing is sent to Postgres and the query is not registered. |
| The engine cannot answer this read (too many rows or too heavy, a value it cannot encode yet) | `Error::Unavailable`, or the fallback when allowed. Engine query refusals are remembered for 60 s. Result-composition and encoding refusals use a separate bounded memo keyed by SQL, binds, catalog, query id and row generation; they expire after 60 s or cease to match after those rows or the catalog change. Different projections and sort orders remain independent. Result-refusal bookkeeping is capped at 256 entries (also limited by the 10 000-query bound) and at the smaller of 1 MiB or 1/64 of `max_memory`; under pressure older refusals may be retried sooner. |
| The engine is not ready (starting, restarting, behind by more than `max_lag`) | The read waits up to `read_wait`, then `Error::NotReady`; the fallback when allowed. After `shutdown()` nothing is waited for: it fails at once, or goes to the fallback when allowed. |

- Unsupported is decided from the statement and the catalog, not from load or lag, so it is reported as an error rather than hidden behind Postgres. It changes only when the catalog does: a column added or dropped, row-level security turned on or off, a grant.
- Every other refusal is a run-time condition: the read waits or fails, and goes to Postgres only when the fallback is allowed (section 7).

- The return is the rows only: `Rows` in core, `Vec<U>` in Diesel. How a read went comes through `.with_trace()` (section 8).
- The caller needs no runtime of its own (section 6, Runtime):
  - an awaited read may be polled by any executor;
  - a blocking read blocks only the calling thread.
- The Diesel call takes no connection.
- The adapter renders the query when the read is awaited, exactly as Diesel would send it. The query's values must be `Send` and live until the read completes.
- Reads inside a transaction stay on the application's own Diesel connection. Streamgres never sees them.

**Watching a query**

```rust
let mut changes = sg.on_change(Sql::new("SELECT id, status FROM tickets WHERE desk = $1").bind(desk)).await?;
while let Some(event) = changes.next().await {
    for change in &event? {
        match change {
            Change::Entered { key, at, row } => { /* … */ }
            Change::Changed { key, at, old, new } => { /* … */ }
            Change::Left { key, at, old } => { /* … */ }
        }
    }
}
```

| Rule | Decision |
|---|---|
| First event | The whole view as `Entered` rows in the query's order (`is_snapshot()`). |
| Later events | Only the rows that entered, changed or left since the event before, each with its key and the commit it is current as of. `from()` is the last event's `to()`. |
| A slow subscriber | Gets one event with the net change per key since its last one (`txns()` says how many view changes it covers; commits the engine applies together count once); nothing queues. |
| Left | Means the row left the view, not that it was deleted in Postgres. |
| Keys | Primary keys of the `FROM`'s tables, skipping one joined on its whole key; a count's one row has a constant key. Stable bytes (`Key::as_bytes`), safe to store. |
| Replicas | Each replica sends every event: skip a change whose `at` is not newer than the last one applied for its key, and set state rather than count events. `at` is the commit a change is current as of, so replicas may label one write differently, but a newer `at` never carries an older row. |
| Restart | The engine's next view is diffed against the last one sent and marked `Cause::Resync`. A process restart starts with a fresh snapshot. |
| Waiting to start | Up to `read_wait` for the rows to load, then `Error::NotReady`; there is no fallback, since Postgres cannot say what changed. |
| Ends | Dropping `Changes`; `shutdown()` ends every stream with `None`; a refused query or a schema change that breaks the statement ends it with `Error::Unavailable` or `Error::SchemaChanged`. |
| Retention | A watched query neither expires nor is evicted while it has subscribers; after the last leaves, its ttl counts from then. |
| Bounds | 10 000 Watches and 10 000 subscribers per Watch; keys up to 4 KiB. |
| Memory | Each Watch's last view counts within `max_memory`, so watched queries can push other queries out; a view's size shows in `status().watches`. |
| A dropped query | When the engine drops a watched query for a passing reason, the Watch registers it again, for up to 10 s, before ending with `Error::Unavailable`. |
| Keyless tables | A table with no primary key is not in the catalog, so neither `load_live` nor `on_change` reads it. |

**Listeners**

```rust
let listener = sg
    .on_change(Sql::new("SELECT id, status FROM orders WHERE status = 'failed'"))
    .name("failed orders")
    .spawn(|event| async move {
        for change in event { /* set state by change.key() */ }
        Ok::<_, MyError>(Flow::Continue)
    })
    .await?;
// later, from anywhere but the handler itself
listener.stop();
listener.stopped().await?;
```

| Rule | Decision |
|---|---|
| Order | One event at a time per listener, in order, on Streamgres's runtime; the engine thread never waits on a handler. |
| `Err` | Logged and counted in `status()`; the listener goes on with the next event, and the failed one is not sent again. |
| Panic | Caught: the listener ends, `stopped()` returns `Error::Panicked` with the message, and `status().stopped_listeners` shows it failed. |
| Stop | The handler returns `Flow::Stop`, or anyone calls `listener.stop()`; the handler finishes the event it is on. Dropping the `Listener` does not stop it. |
| Shutdown | Every listener is asked to stop and given `Config::shutdown_wait` (10 s) to finish its event, then aborted (`stopped()` returns `Error::Stopped`); pending changes are dropped. |
| Typed rows | A Diesel query's `on_change::<U>(&sg)` reads each row through `U`'s `FromSqlRow`, off the engine thread. Registration errors are Streamgres `Error`s. |
| Names | `.name()` labels a subscription for `status()` and logs; the call site by default. Not unique, never looked up. |
| Status | `status().watches` lists each Watch (SQL, position, rows, memory) and its live subscriptions (kind, position, pending changes and commits, oldest pending, merged events, errors, handler time); `stopped_listeners` keeps the last 64 that ended. |

## 3. Startup: what is set in `Config`

| Setting | Default | Meaning |
|---|---|---|
| `Config::new(database_url)` | required | The database: Streamgres's own pool, the feed, snapshot exports and the slot (section 6). Building a `Config` does no I/O. |
| `.max_connections(n)` | 8 | Connections in Streamgres's own pool. |
| `.schemas([..])` | `public` | The schemas whose tables are carried. |
| `.max_memory(bytes)` | 256 MiB | What all kept rows may weigh together. |
| `.default_ttl(ttl)` | 5 min | The ttl of a read that names none. |
| `.start_timeout(d)` | 30 s | How long `start()` waits for readiness, and how long one engine may take to start. |
| `.read_wait(d)` | 5 s | How long a read waits for memory (a loading query, an engine not ready) before `Error::NotReady`. |
| `.max_lag(d)` | 2 s | How far behind Postgres memory may be and still answer; also how old a settling query's last exact rows may be. |
| `.fallback_to_postgres(b)` | false | Whether a read memory cannot answer goes to Postgres instead of failing (section 7). |

- Setup is an administrator's job, done once: `CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA …` over every schema in `schemas([..])`, with `publish_via_partition_root = true` when a schema has partitioned tables. The library installs nothing in the database except its own replication slot, and needs no DDL event trigger.
- A table whose changes arrive without its primary key is left out with a warning too: one with `REPLICA IDENTITY USING INDEX` on an index that lacks a primary key column or only `INCLUDE`s it, or a `DEFERRABLE` primary key and the default identity. One such partition leaves out its whole table.
- Unlogged tables are left out with a warning, as tables without a primary key are: Postgres never publishes them, so the feed could never keep them current, and their reads are unsupported.
- `Streamgres::start(config)` connects, checks the publication, starts the engine and waits up to `start_timeout` for it to be ready:
  - a missing `streamgres` publication, one that leaves out a table of the schemas, one that sends a partitioned table's changes under its partitions' names (a root's result would never change), or one that streams a table through a row filter or a column list (memory would hold an incomplete table), is `Error::Setup` naming the SQL to run; no wait mends it;
  - one deadline, `start_timeout`, covers the publication check, the readiness wait and initial type discovery. If no time remains for type discovery, the background watcher retries it once the catalog is available;
  - an engine not ready in time does not fail the start: `start()` returns, and reads wait for the engine (section 7).
- A failed `start()` returns at its deadline and leaves cleanup to the supervisor.
- `shutdown().await` stops the engine and waits for cleanup, including dropping its replication slot. Concurrent shutdown calls wait for the same supervisor join. Dropping the last handle starts the same cleanup in the background without waiting; process exit can cut it short.
- Every engine start drops this library's replication slots that have been inactive for 10 minutes, the slots a crashed process left behind. It needs PostgreSQL 17 or later (`inactive_since`); on older servers it logs a warning and skips.
- Fixed, not in `Config`:

| Value | Setting |
|---|---|
| Publication | `streamgres` |
| One query at most | 32 MiB and 100 000 rows; a larger query is `Error::Unavailable`, or the fallback's when allowed |
| Fallback | 8 reads at once, waiting at most 1 s for a turn and taking at most 10 s |
| Unsupported statements | an error, never sent to Postgres |
| Inactive slots dropped after | 10 min (PostgreSQL 17+) |
| Queries kept at most | 10 000, a bound on bookkeeping; the byte budget normally binds first |
| A query loading or settling is dropped as stuck after | 10 s, whatever `read_wait` is; its next read registers it again |
| A refusal is remembered for | 60 s |
| Sweep | every 1 s |
| Source WAL sampling | every 200 ms |
| Type refresh check | every 250 ms |
| Restart backoff | 1 s, doubling to 30 s |
| Engine storage reads at once | 4 |

## 4. Retention and eviction

**ttl**

| Rule | Decision |
|---|---|
| Values | `Ttl::Immediate` (freed at the next sweep after its last read), `Ttl::After(d)` (a `Duration` converts), `Ttl::Forever`. |
| For one read | The read's own `.ttl()`; without it, `default_ttl`. |
| Several reads of one query | The longest ttl any read asked for stands while the query is kept. Reads answered from a thread's local copy apply their ttl too. |
| Freed when | Ready, and unread for longer than its ttl. Checked every second. |
| Not freed by ttl | A query still loading or settling. Only a stuck one goes. |

**Budgets**

| Limit | When it is hit |
|---|---|
| `max_memory` | The least recently read queries go first. `Ttl::Forever` queries are eligible too, after every other. About 1/16 of the queries go per pass until the total fits. |
| One query's size (32 MiB, 100 000 rows) | That query is refused (remembered for 60 s): `Error::Unavailable`, or the fallback when allowed. |

- An evicted query is unsubscribed from the engine. Its next read registers it again and waits for it to load.
- A kept result is identified by its node layout, root, full ordering, post-filters, projection and catalog. Queries that differ only in projection share the underlying rows and one composed ordering.

## 5. Freshness and schema changes

- The engine answers only while all of these hold, with a 2 s bound:
  - a source WAL position sampled within the bound has been applied;
  - the engine has heard the feed within the bound;
  - its own queueing delay is within the bound.
- Positions are sampled every 200 ms on an ordinary connection (`pg_current_wal_lsn()`, or `pg_last_wal_replay_lsn()` on a standby). A busy feed replaying old WAL cannot look fresh.
- A read does not see the application's own just-committed write until the feed applies it. Read-your-writes (waiting on a WAL position) is not in v1.
- Schema changes are not followed in place. At start the engine records every table's columns and type OIDs in the configured schemas. The change feed describes a table (a `pgoutput` `Relation` message) before the first row written to it after its shape changed; when that description differs, or names a table created since, the engine stops and the supervisor starts a new one, which reads the schema as it is.
- After every restart, schema change or crash alike, the new engine registers again every query the old one kept and had not yet expired, parsed against the new catalog, keeping its last read and ttl. A query the new schema cannot answer (a dropped column) is left out, and its reads are unsupported. Reads wait while the queries load again, and fail past 5 s unless the fallback is allowed (section 7).
- A schema change is noticed only at the next write to the changed table. Until then, reads of a table whose columns changed without a write may be answered from rows of the old shape, and a dropped table stays in memory until its queries expire.

## 6. Connections

| Work | Connection |
|---|---|
| Memory hit | None |
| Fallback reads | A checkout from Streamgres's pool |
| Catalog, publication check, custom types, reader check | A checkout from Streamgres's pool |
| WAL position sampling | One connection of its own to the database, apart from any pool |
| Loading a query's rows | The engine's storage connections (4), each read one simple-query batch (`BEGIN`, snapshot import, `SELECT`, `COMMIT`) in Postgres's text format |
| WAL replication, exported-snapshot minting, slot create and drop | Dedicated connections |

- Streamgres's pool is its own: `max_connections` connections to the database, opened on demand and kept idle. The application's pool is never used or sized for it.
- A checkout is exclusive and outside a transaction. A successful operation normally returns it. Failure, timeout, cancellation and unwinding discard it. Fallback in permissive SQL mode discards the checkout even after success, since arbitrary read expressions can change session state.
- The role in `database_url` needs replication privileges and read access to the carried tables.
- `Debug` of a `Config` shows the database URL only as its parsed user, hosts, ports and database (and `password=***` when one is set), never the string itself.

**Runtime**

- Streamgres runs a Tokio runtime of its own, two `streamgres-io` threads, created by `start()`. Its pool checkouts and connection drivers, fallback reads, reader checks, type refreshes, timeouts and background tasks run there.
- A read answered from memory never leaves the caller's thread: no hop, no runtime.
- Any other read runs as a task on that runtime:
  - an awaited read waits on the task's handle;
  - a blocking read waits on a channel.
- Dropping an awaited slow read cancels its queued task. Once an origin task has begun database work, it retains its concurrency permit until it finishes or times out; cancellation cannot free a turn while SQL is still running.
- The runtime outlives the engine that uses it. When the last handle goes, it is shut down from a thread of its own, so a handle may be dropped anywhere, an async context included.

**Only Streamgres's own connections**

- Streamgres never uses or borrows the application's pool. Fallback reads, catalog work, reader checks and storage reads all run on its own connections, on its own runtime. Why: the application's load cannot starve Streamgres's checks and Streamgres's fallback reads cannot starve the application's writes; errors keep Postgres's real SQLSTATE; storage reads stay one simple-query batch; and no read ever needs the caller's runtime.
- The cost is connections per process: `max_connections`, the storage reads, the feed, snapshot minting and the sampling connection. Size `max_connections` and the server's own `max_connections` for the number of replicas.
- The role in `database_url` reads on behalf of every caller: give it read access to the carried tables only.
- Admission excludes every RLS-enabled table, including for bypass roles: the WAL stream does not enforce row policies. A GRANT, REVOKE or role membership change takes effect within five seconds: an authorization check expires after that and is made again; there is no trigger to signal it sooner. Failed revalidation cannot authorize a memory read. Immediate revocation still requires coordinating with the application.
- A schema change or an expired authorization check needs a fresh reader check on a pool connection; while every pool connection is held by slow fallback reads, warm queries fall back until one frees.
- Source-position sampling has a connection of its own, so a pool saturated by fallback reads cannot starve it and turn every read into a fallback. It samples the configured database, primary or standby. Each sample has a two-second deadline covering connecting, execution and decoding; a failure records its cause, drops the connection, leaves freshness to expire and retries.
- Streamgres's own `Session` declares every bind by its type OID, custom types included, as the application's own driver does; `unknown` would let Postgres infer a type the bind alone decides.
- A fallback read's failure reaches the caller as `Error::Origin(SessionError)`:

| Variant | Meaning | Reliable for retry decisions |
|---|---|---|
| `Database { code, message }` | Postgres refused or failed the statement | `code` is the SQLSTATE Postgres returned. |
| `Timeout` | Postgres cancelled it for `statement_timeout`, or a Streamgres deadline (the fallback's 10 s) passed | Streamgres's own deadlines always. Postgres's: told from a cancel request by its message, best effort for an untranslated server. |
| `Cancelled` | Postgres cancelled it on request (`pg_cancel_backend`, a client cancel) | As for `Timeout`: both share SQLSTATE 57014. |
| `Other` | The connection, protocol, pool or task | This category does not determine whether retrying will help. |
Diesel reads continue to return `QueryResult`. Known SQLSTATE values map to the corresponding Diesel database error kinds. Other Streamgres failures, including timeouts and cancellations, are boxed inside `QueryBuilderError` as a downcastable `streamgres::Error`.

## 7. Fallback

- Memory is the only source by default: every answer is a state the cache held exactly, and a query's answers never go back in time. Postgres is at another state, and no position from a Postgres read tells which (visibility order is not commit order, and the write location trails visible commits under asynchronous commit), so the two cannot be mixed safely. A read memory cannot answer waits, then fails: a loading query or an engine not ready waits up to 5 s, then `Error::NotReady`; a read over a budget, a refused query or a value that does not encode is `Error::Unavailable` at once. An engine not ready still checks the statement against the database's catalog first, so an unsupported one is `Error::Unsupported` without waiting.
- `Config::fallback_to_postgres(true)` gives up that promise for availability: those reads go to Postgres instead of failing, and an answer may then be newer than the next one from memory. Each reason a read cannot come from memory is a defect to drive down, not a reason to fall back.
- A read of a query whose rows are not exact never goes to Postgres, even with the fallback allowed. A query loading for the first time is waited for, up to `read_wait` (5 s), then the read is `Error::NotReady`. A query settling after a change (a storage read out, such as a `LIMIT` window's refill) answers with its rows as they last were exact: the cache holds its changes back and applies them, in order, once it settles. Past `max_lag` settling, or past the row limit in held-back changes, they are applied and reads wait as for a first load. So a query's answers never go back in time and never show a state that did not exist.
- With the fallback allowed, Postgres answers every other read memory cannot answer at run time (not ready, budgets, values not yet encodable) over a checkout of Streamgres's pool. At most 8 run at once; a read waits up to 1 s for a turn (else `Error::Busy`) and takes up to 10 s (else `Error::Origin`). The rows are Postgres's own binary bytes.
- An unsupported statement is always an error and never reaches Postgres; the trace says `Unsupported`.
- A budget decides only whether memory answers, never whether a statement may reach Postgres. A statement whose bind values exceed the evaluation budget (the smaller of 1 MiB and 1/16 of the entry budget) is classified by its SQL shape, bind count and types, and the reader's permissions. Admission skips bound parsing for oversized values. The debug log still fingerprints the binds. Only an admitted statement falls back.

- Fallback only accepts a single read statement and runs it in a read-only transaction with transaction-local server timeouts. The built-in pool batches transaction and timeout setup, prepares the read to preserve column metadata for empty results, and pipelines execution with rollback on reusable checkouts. It recycles a checkout only after PostgreSQL confirms rollback, including after a failed read. This API expects application-controlled SQL. Use a least-privilege database role for fallback.
- A fallback read runs as its own task and holds its turn until the work completes or reaches its deadline, even if the caller is cancelled. The built-in pool aborts the connection driver when discarding a session.
- Degraded-engine reads are validated against a source catalog before fallback. This admission check is single-flight and memoized for 250 ms. Failure to obtain that catalog is a visible readiness error, rather than permission to execute unclassified SQL.
- On an established built-in connection, a typical fallback read waits for three exchanges covering setup, preparation, and execution with any rollback. Cold type lookups can add waits. Prepared fallback statements are not cached. The manual `concurrent_fallback_benchmark` test reports read latency and pool wait for the built-in path.
- The reader check runs once per catalog version. It catches tables whose name resolves elsewhere under the connection's search path, and tables the role may not read. Reads of those tables are unsupported.
- `Status` counts `fallbacks` (Postgres answered) and `fallback_errors` (busy, timed out or failed).

## 8. Tracing and status

| Call | What it gives | Cost |
|---|---|---|
| `sg.load_live(sql).with_trace().await` / `q.load_live(&sg).with_trace().await` | The rows and a `Trace`: who answered (`Memory`, `Postgres`, `Unsupported`, `Failed`), why not memory, rows, time taken and the lag at the time of the read. Core tracing returns a trace even when execution fails. Diesel tracing returns `None` for the trace if rendering or parameter metadata lookup fails before execution. | Builds the trace for that read only. |
| `sg.status()` | Whether the engine runs, its replication slot, lag, the queries and memory it holds, and counts since start: memory hits, fallbacks, fallback errors, unsupported reads, evictions and restarts. | No I/O. |

- The place of a read is captured with `#[track_caller]` on `load_live`, and the adapter passes on its own caller's place; it appears in the debug log of a read that fell back.
- A read that falls back is logged at debug level with its query id, place and reason. `Sql` debug output contains only counts.
- `cargo run --release --bin warm_reads -- <dsn> [callers] [seconds] [async|blocking]` measures warm reads through the public API: it warms every query it times until memory answers it, runs concurrent callers that each stop at their own deadline, and reports throughput, p50 and p99 with the share memory answered, so a run that was not warm throughout shows it. Each run creates and owns uniquely named fixtures. Async readers yield periodically between measured reads, and a run fails if any caller records no samples.

- Memory hits are counted only after binary encoding. Unsupported and failed demo reads are not labeled as PostgreSQL answers or counted as successful fallbacks.

## 9. What the engine answers exactly in v1

A query is answered from memory only if every column it returns or compares holds values exactly as Postgres does. Anything else is unsupported (section 2), which is an error. Columns added with unmodeled or unknown OIDs follow that same policy.

| Column type | Returned | `=`, `IN` | `<`, `>`, `BETWEEN`, `ORDER BY` |
|---|---|---|---|
| `int2`, `int4`, `int8`, `oid` | Yes | Yes | Yes |
| `bool` | Yes | Yes | Yes |
| `text`, `varchar`, `name`, `"char"` | Yes | Yes (deterministic collation) | Only with a byte-order collation (`C`, `POSIX`, `C.UTF-8`, `ucs_basic`, `pg_c_utf8`) |
| `uuid` | Yes | Yes | Yes |
| enum | Yes | Yes | No (Postgres orders by declaration) |
| `float4`, `float8` | Yes; a `float4` arriving by the feed is read as the `float4` its text names | Yes | No (NaN ordering differs) |
| `json`, `jsonb` | Yes, as Postgres sends it: a `json` value as written, a `jsonb` value in its one spelling, numbers' scale kept | No | No |
| `numeric` | Yes, byte for byte, display scale included | Yes, by value (`1.5 = 1.50`) | Yes; `NaN` above every number, the infinities at the ends |
| `timestamp`, `timestamptz`, `date`, `time` | Yes, as Postgres's own microseconds or days; the infinities, BC dates and `24:00:00` included | Yes, with a bind of the column's own type | Yes |
| `char(n)` | No (padding comparison) | No | No |
| `timetz`, `bytea`, `interval`, arrays, other types | No | No | No |

- Times are held as the integers Postgres stores. The feed reads their text under a session pinned to `DateStyle=ISO`, `TimeZone=UTC` and `extra_float_digits=1`, whatever the server's defaults; storage reads compute the integer in SQL with no session setting, since a pooled read cannot rely on one. A string literal against a time column is refused.
- A literal with a point or an exponent is `numeric`, as in Postgres. Against a `float` column it becomes a `float8`, as Postgres casts it; a `float` value against a `numeric` column is refused, because Postgres would compare the two as floats.
- Bind values arrive in Postgres's binary format with their type OIDs. A bind whose type does not compare with its column the way Postgres compares them is refused.
- Custom type OIDs (enums, domains) are read at start. A watcher checks catalog identity every 250 ms, including its first observation, and retries failed refreshes without marking them complete; 250 ms is the polling interval, not a completion deadline. Unqualified names use PostgreSQL type visibility for the configured search path. An awaited or blocking Diesel read that names an unknown type refreshes once and renders again; refresh errors preserve the underlying query error.

**SQL shapes**

| Shape | Answered |
|---|---|
| Quoted and qualified names; a table outside `public` qualified by its bare name | Yes |
| `$n` binds, `AND`/`OR`/`NOT`, `IN`, `= ANY($n)`, `!= ALL($n)`, `BETWEEN`, `IS [NOT] NULL` | Yes |
| `ORDER BY`, `LIMIT`/`OFFSET`, `COUNT(*)`, `SELECT *` | Yes |
| `INNER`, `LEFT` and `RIGHT` joins on equality keys; aliases, self-joins, composite keys | Yes |
| `USING` and `NATURAL` joins with same-type common columns | Yes |
| Filters on a join's nullable side, including anti-joins (`WHERE child.id IS NULL`) | Yes |
| Ordering by a joined column with `LIMIT`/`OFFSET` | Yes; the full candidate rows are composed, then windowed, within the budgets |
| `FULL` and `CROSS` joins, non-equality or computed keys, predicates comparing two joined tables | No |
| `USING` needing type coercion, `NATURAL` with no common columns, aliases of a parenthesized join | No |
| `DISTINCT`, aggregates other than `COUNT(*)`, `GROUP BY`, functions, extra expressions beside `*` or `COUNT(*)` | No |

Joins are translated into the engine's existing join model; no engine, storage or replication change is needed for them. Join results are checked against Postgres cell by cell, for named cases and every two-edge `INNER`/`LEFT`/`RIGHT` chain, star and nested arrangement, before and after inserts, updates and deletes.

**Join planning** (`sync::plan`, ported from main's `client::plan`)

- Every inner edge has a driver: the side whose rows decide which rows of the other side are read. A node nothing drives is read whole.
- Before a join registers, each node that may be compared is sized twice: alone, on its own filter, and narrowed, with its inner subs applied. A `LIMIT` is left out of both sizes.
- Sizes are Postgres's `EXPLAIN` estimates and join-column statistics, asked in one batch per tree. A size that cannot be estimated is counted with a capped `count(*)` instead.
- The tree is sized from the leaves up. A node is read whole or driven by its subs, whichever holds fewer rows; driven, it holds its narrowed size plus what each driving sub holds.
- A sub named only under an `OR` must drive for the narrowing to count, so one too big to drive leaves the node read whole. A required sub drives when it costs no more than what the node keeps so far, smallest first.
- A page holds its window at most, is never read whole, and has every bounded sub drive it. A tie reads a node whole, except a page.
- A node an outer edge drives is already narrowed, so it drives everything below it and is never sized.
- A tree with no plan within the read row limit (100,000) is refused with the tables named, and the read fails with `Error::Unavailable`; a page is never refused, since its window bounds it.
- The outcome is remembered per tree, literals included, for 10 minutes, at most 10,000 of them. A failed size is not remembered, so the next read sizes the tree again.
- Estimate answers are remembered for a day, at most 300,000, and a table's are forgotten as soon as its size in `pg_class` moves (checked every 5 minutes).
- Planning runs on the engine thread between the cache and the service, so a query without inner joins passes straight through and keeps its order.
- Main's preferred-side setting is left out: the library has no knob for it, and a tie reads the node whole as main did by default.

## 10. Engine-side changes in this branch

Brought in, because the library cannot run without them:

| Change | Why |
|---|---|
| The server removed; it lives on `main` | The library is the engine without axum, WebSockets, the profiler or jemalloc; the server's telemetry, text parser, watched tables and environment settings went with it. |
| Opaque `Position` (`u128`); `sync::pg::Lsn` holds WAL locations | The cache and runtime order by position, not by Postgres's `X/Y`. Postgres logs still print `X/Y`. |
| Columns carry `type_oid`, `element_oid`, `collation`, `enum_type`; tables their declared order | Encoding rows for Diesel, the exactness check, `SELECT *` order. |
| `parse_select` and prepared statements | Parses ORM `SELECT`s with binds. |
| Settle reports (`Notice::Unsettled`) | The cache never answers from rows a storage read is still filling. |
| Tables quoted part by part (`"schema"."table"`) | Tables outside `public` could not be read at all. |
| Schema changes restart the library's engine instead of a DDL trigger (section 5) | The library needs no event trigger, which only a superuser can install. |
| Kept queries register again after every engine restart | A restart, from a schema change or a crash, does not leave every query cold. |
| The publication check refuses partition names, row filters, column lists and a `publish` list missing a kind of write; unlogged tables are left out (from main's #48) | A partitioned table's result never changed, a filtered table was held incomplete, and an unlogged table made `start()` fail for good. |
| Exact times (from main's #43) | Timestamps were held as milliseconds, so ordering and equality below a millisecond were wrong, and one `timestamp 'infinity'` kept its table from ever loading. Dates and times are now served from memory. |
| The feed reads a `float4` as the `float4` its text names | Its shortest text widened as a `float8` named a different number, so every read of the column fell back after the first write. |
| No fallback to Postgres by default (`Config::fallback_to_postgres` opts in) | Postgres is at another state than the cache, and no position from its read says which, so mixing the two let a query's answers go back in time. |
| Reads wait for a loading query, and a settling query answers with its last exact rows | A read of either went to Postgres, which may be ahead of the cache, so one query's answers could go back in time, and differ from what `on_change` will describe. |
| A window refills when held rows worsen in place past its frontier | Only a removal asked for a refill, so updates pushing rows down could leave a `LIMIT` query showing rows past better ones still in storage, answered from memory with no read out. Every shown top-`L` is now asserted exact whenever no read is out. |
| `sync::pg::binary` for the exact types only | Decodes binds and encodes rows. |
| JSON kept as Postgres writes it | It was rewritten into one standard form for comparisons the parser never allows, so a `json` value lost its spelling and a `jsonb` number its scale (`2.50` came back `2.5`). |
| Exact `numeric` (from main's #43) | A decimal literal is `numeric`, as in Postgres, so `= 0.3` no longer matched `0.30000000000000001` from memory; numeric results are served from memory instead of falling back. |
| Logs through the `log` crate | The application's logger decides what is kept; fallback reads log at debug level. |
| The join planner, its plan cache and Postgres estimates (from main's `client::plan`) | Without it every inner join was driven from its main table, so a join filtered on its joined table read the main table whole and failed past 100,000 rows. |

Left out, for separate PRs:

| Change | Effect of leaving it out |
|---|---|
| Exact `timetz`, `interval`, bytea; JSON comparisons; reading Postgres in binary | A statement returning or comparing those is `Error::Unsupported`. |
| Postgres comparison rules in the engine (floats, NaN, collations) | Float ordering and non-C text ordering go to the fallback. |
| Slot ownership by advisory lock | A process that dies without cleanup leaves its slot behind until the next engine start drops inactive ones older than 10 minutes, on PostgreSQL 17+. |
| Source lag reported by the feed (`behind`) | Freshness comes from the 200 ms samples alone. |

## 11. The ticket desk

- A small showcase of the whole API: `nix run .#desk` in `demo` starts Postgres with the publication through services-flake, then the desk on http://127.0.0.1:8080.
- One `diesel-async` pool for writes, and one `Streamgres` with its own pool and runtime for every read. No libpq.
- Every `Config` setting is set. The organizations are warmed at start with `.wait()` from a blocking task, and kept with `Ttl::Forever`.
- Diesel reads: the queue (an enum bind, ordered by priority, `LIMIT`), per-status counts (`COUNT(*)`), a ticket with its agent and its comments with their authors (`LEFT JOIN`). Each is read with `.ttl(..)` and `.with_trace()`.
- Raw SQL: the page sends any statement with JSON parameters, bound through `Sql::bind`, read with `Ttl::Immediate`, and decoded cell by cell from `Rows`, `Row` and `Column`.
- Every answer carries its trace. A failure names the Streamgres `Error` behind it.
- A status change is written to Postgres, then read back through Streamgres until memory shows it, and the page reports how long that took.
- A background writer, switched on from the page, makes a write every 300 ms. The status panel shows `sg.status()`.
- Ctrl-C stops the server and calls `sg.shutdown()`, which drops the replication slot.

## 12. Known limits of v1

- `.wait()` is for synchronous code. Inside a `LocalSet` on a multi-thread Tokio runtime, a read that must wait (a miss) panics: Tokio cannot move a `LocalSet`'s pinned tasks off the thread, so it forbids blocking there. A memory hit returns before any blocking and works anywhere. Async code, a `LocalSet` included, uses `.await`.
- Every reason a read cannot come from memory fails it by default: an engine restart for a schema change (section 5) is a read outage until the engine is back; reads over a budget fail rather than run on Postgres.
- A schema change is noticed only at the next write to the changed table (section 5).
- An idle database is ready at start once the server's keepalive passes the latest sample; on PostgreSQL 17 against a primary that took about 0.55 s, measured. Older servers and standbys are not measured.
- A step that changes a Watch's rows still joins and walks every row of its statement, O(rows): about 3.5 ms at 50 000 rows on a laptop. Only changed rows are sorted, projected and keyed. Following the engine's deltas instead would make it O(change).
- Pending changes are counted in `status()` but not in `max_memory`: a slow subscriber keeps the view it last took alive until it takes the next event.
- A listener's handler that panics is also printed by the process's panic hook.
- Under asynchronous commit a commit is visible before its WAL is written, so memory may trail Postgres by `max_lag` plus up to three `wal_writer_delay` (600 ms by default). Sampling the insert position instead could stall an idle database, since it can sit past a page header the feed never reaches.

## 13. Open for review

1. **Fixed values.** Decided: `read_wait` and `max_lag` moved into `Config`, being the app's own trade-offs now that reads do not fall back. The per-query budgets stay fixed until someone needs them raised.
2. **Exact types from main.** Done: `numeric`, timestamps, dates and times are held as Postgres holds them, and JSON is returned byte for byte. Comparing JSON (main's `jsonb` equality) is left out.
3. **Idle start.** Decided: no change. The server already sends a keepalive once it has read past WAL with nothing for the slot, so an idle start took about 0.55 s (section 12).
