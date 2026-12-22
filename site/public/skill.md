---
name: streamgres
description: >-
  Keep SQL query results live on an existing PostgreSQL with Streamgres: the
  `streamgres` Rust crate (a live query cache in a service) or the Streamgres
  server (unmodified Zero clients without zero-cache). Use when a task names
  Streamgres, or needs PostgreSQL query results that stay current without
  polling in a Rust service or a Zero app.
---

# Streamgres for coding agents

Streamgres reads PostgreSQL's logical replication stream and keeps query
results current: a subscriber gets the rows once, then only the rows that
enter, leave or change. The data and every write stay in PostgreSQL.

The docs are plain Markdown at each page's path plus `.md`
(`/docs/concepts/limits.md`); `/llms.txt` lists every page. Read those, not
the HTML.

## 1. One question decides the setup

| Who reads the live results? | Use | Start from |
| --- | --- | --- |
| A Rust service | The `streamgres` crate, 0.1.2 | `/docs/start/library.md` |
| Browser or app clients on `@rocicorp/zero` 1.9 | The Streamgres server (`main` branch) | `/docs/start/server.md`, `/docs/integrations/migrate-from-zero-cache.md` |
| Anything else | Not supported directly yet | Tell the user; do not invent a client |

## 2. Check PostgreSQL before writing code

Run these and fix what fails; most setup errors come from here.

```sql
SHOW wal_level;                                  -- must be 'logical' (restart after changing)
SELECT pubname FROM pg_publication;              -- library: needs 'streamgres'
SELECT rolreplication FROM pg_roles WHERE rolname = current_user;  -- must be true
```

- Every table to serve needs a primary key; tables without one are left out.
- Library: `CREATE PUBLICATION streamgres FOR TABLE …` covering the served
  schemas (`public` by default). `Streamgres::start` fails with `Error::Setup`
  and the SQL to run when it is missing.
- Server: `STREAMGRES_MASTER_PG_DSN` must be a superuser; the server creates or
  validates its own publication and DDL triggers.

## 3a. Recipe: a Rust service

```toml
[dependencies]
streamgres = "0.1.2"
tokio = { version = "1", features = ["full"] }
```

```rust
use streamgres::{Config, Sql, Streamgres};

// Start once and share the handle: clones share one engine.
let sg = Streamgres::start(Config::new(database_url)).await?;

// Read through it wherever the service would have queried PostgreSQL.
let rows = sg
    .load_live(Sql::new("SELECT id, status FROM tickets WHERE org_id = $1").bind(org_id))
    .await?;
for row in rows.iter() {
    // Binary PostgreSQL format: bigint is 8 big-endian bytes; None is NULL.
    let id = i64::from_be_bytes(row.bytes(0).ok_or("NULL id")?.try_into()?);
}

sg.shutdown().await; // on service shutdown
```

- The first read of a query goes to PostgreSQL while it loads; later reads are
  from memory. Check with `.with_trace()` → `(rows, trace)`, `trace.served`.
- Blocking code: `.wait()` instead of `.await`. Not inside an async runtime.
- Tune with `Config`: `max_memory` (256 MiB), `default_ttl` (5 min),
  `max_connections` (8), `schemas` (`public`), `start_timeout` (30 s).
- Served from memory: filters, `ORDER BY`, `LIMIT` / `OFFSET`, `COUNT(*)`, and
  `INNER` / `LEFT` / `RIGHT` joins on equality keys. `GROUP BY` or a function
  returns `Error::Unsupported`; it is never sent to PostgreSQL silently.
- A read right after the service's own write may not include it until the
  change stream applies it. Read PostgreSQL directly when a request must see
  its own write.

## 3b. Recipe: a Zero app

1. Environment: `STREAMGRES_PG_DSN`, `STREAMGRES_MASTER_PG_DSN`,
   `STREAMGRES_QUERY_URL`, `STREAMGRES_MUTATE_URL`. Existing `ZERO_UPSTREAM_DB`,
   `ZERO_QUERY_URL`, `ZERO_MUTATE_URL`, `ZERO_APP_ID`, `ZERO_SHARD_NUM` are read
   as they are.
2. The query endpoint must report the user:
   `handleQueryRequest({handler, schema, request, userID})`. With the older
   three-argument form, every connection is refused `Unauthorized`.
3. Scope every named query to the user in the query endpoint
   (`assignee_id = <user>`, `EXISTS (members WHERE … user_id = <user>)`). Take
   the user from credentials, never from query arguments. Rows reach clients
   whole: put columns some users must not see in a separate table.
4. Client: `new Zero({ server: 'http://<host>:4848/zero', … })`; `/zero` is
   `STREAMGRES_BASE_PATH`.
5. Production: `STREAMGRES_GROUP_TTL_MS=3600000`, one replica
   (`strategy: Recreate`), readiness on `/healthz`, 30 s shutdown grace.

## 4. Write queries the server accepts

The library's rules are in 3a. For the server, accepted: `AND`, `OR`, `=`, `!=`, `<`…`>=`, `IN`, `NOT IN`, `IS [NOT] NULL`,
`ORDER BY` with `LIMIT`, `LEFT`/`RIGHT`/`INNER` joins, `EXISTS` (also inside
`OR`), per-parent limits.

Refused by name, never run slowly:

| Refused | Instead |
| --- | --- |
| `LIKE`, `ILIKE` | Search elsewhere, such as PostgreSQL full-text search, then subscribe by ids (`id IN (…)`) |
| `COUNT`, `GROUP BY` | Keep the number in a column your writes maintain, and subscribe to that row |
| `NOT EXISTS`, JSON operators | Store the condition as a column |
| A read over 100,000 rows, or over 10 s | Add a filter or a `LIMIT`; index the child's join columns |

## 5. When it goes wrong

| Symptom | Read |
| --- | --- |
| Server will not start, or never ready | `/docs/operate/troubleshooting.md` |
| `Unauthorized`, `SchemaVersionNotSupported` | `/docs/operate/troubleshooting.md` |
| A query refused | `/docs/concepts/limits.md`, then `/docs/concepts/planning.md` |
| Library reads always from PostgreSQL | `trace.served`; `/docs/operate/troubleshooting.md` |
