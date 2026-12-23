<p align="center">
  <img src="docs/images/banner.svg" alt="Streamgres: your PostgreSQL, live. One UPDATE moves flight 214 to another gate, and only the three boards showing it change." width="100%">
</p>

<p align="center">
  <a href="#quick-start"><b>Quick start</b></a> &nbsp;·&nbsp;
  <a href="#performance"><b>Performance</b></a> &nbsp;·&nbsp;
  <a href="#what-works-and-what-doesnt-yet"><b>What works</b></a> &nbsp;·&nbsp;
  <a href="#documentation"><b>Docs</b></a> &nbsp;·&nbsp;
  <a href="https://discord.gg/BXGjTwPUHh"><b>Discord</b></a>
</p>

<p align="center">
  <a href="https://crates.io/crates/streamgres"><img alt="Version on crates.io" src="https://img.shields.io/crates/v/streamgres?color=111110&labelColor=ff6a13"></a>
  <a href="LICENSE"><img alt="Apache-2.0 license" src="https://img.shields.io/badge/license-Apache--2.0-111110?labelColor=ff6a13"></a>
  <a href="https://discord.gg/BXGjTwPUHh"><img alt="Join the Discord" src="https://img.shields.io/badge/discord-join-111110?labelColor=ff6a13"></a>
</p>

**Streamgres is a live query and sync engine for PostgreSQL.** Ask a question once, and the answer stays up to date: when a row changes, every screen showing it changes too. There is no polling, no cache to clear and no query to run again.

It works with the PostgreSQL you already have, and it runs in production in [Xyne Spaces](https://xyne.ai).

## One write, only the screens that need it

A support desk has these queries open. Someone closes a high-priority ticket:

```sql
UPDATE tickets SET status = 'closed' WHERE id = 1842;
```

| Open on a screen | What arrives |
| --- | --- |
| `WHERE team_id = 3 AND status = 'open'` | Ticket 1842 is removed |
| `WHERE priority = 'high' AND status = 'closed'` | Ticket 1842 is added |
| `WHERE team_id = 9` | Nothing, and no work is done |

The write can come from anywhere: your app, `psql`, a cron job or another service.

## What it replaces

| If you do this today | You also have to | With Streamgres |
| --- | --- | --- |
| Poll every few seconds | Re-run every query, mostly to learn that nothing changed | Changes arrive when they commit |
| `LISTEN` / `NOTIFY` and a push service | Announce every write, then query again to see what changed | The changed rows themselves arrive |
| Cache results | Work out which entries each write makes stale | Results update themselves |

## Quick start

| | [Rust library](#rust-library) | [Sync server](#sync-server) |
| --- | --- | --- |
| **Use it to** | Read live results from memory inside a Rust service | Keep browsers and apps in sync over a WebSocket |
| **You need** | Rust 1.88+ and PostgreSQL | Those, plus an app that uses [Zero](https://zero.rocicorp.dev) 1.9 |
| **Get it** | [`streamgres`](https://crates.io/crates/streamgres) on crates.io | This repository |

**Just curious?** This runs the engine on a small example and shows which queries each write reaches. It needs only Rust, not a database:

```bash
git clone https://github.com/juspay/streamgres && cd streamgres
cargo run --bin streamgres
```

### Rust library

**1. Start a PostgreSQL to try it on,** with logical replication turned on:

```bash
docker run -d --name streamgres-pg -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres postgres:17 -c wal_level=logical
```

Give it a few seconds to start, then add a table and publish its changes:

```bash
docker exec -i streamgres-pg psql -U postgres <<'SQL'
CREATE TABLE tickets (id bigint PRIMARY KEY, team_id bigint, status text);
INSERT INTO tickets VALUES (1, 3, 'open'), (2, 9, 'open');
CREATE PUBLICATION streamgres FOR TABLE tickets;
SQL
```

**2. Create a project:**

```bash
cargo new live-tickets && cd live-tickets
cargo add streamgres@0.1.2
cargo add tokio --features full
```

**3. Read a query,** in `src/main.rs`:

```rust
use std::time::Duration;
use streamgres::{Config, Sql, Streamgres};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = "postgres://postgres:postgres@localhost:5432/postgres";
    let sg = Streamgres::start(Config::new(url)).await?;

    for _ in 0..30 {
        let query = Sql::new("SELECT id, status FROM tickets WHERE team_id = $1").bind(3i64);
        let (rows, trace) = sg.load_live(query).with_trace().await;

        for row in rows?.iter() {
            // Cells arrive in PostgreSQL's binary format.
            let id = i64::from_be_bytes(row.bytes(0).ok_or("no id")?.try_into()?);
            let status = std::str::from_utf8(row.bytes(1).ok_or("no status")?)?;
            println!("ticket {id} is {status}, from {:?}", trace.served);
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }

    sg.shutdown().await;
    Ok(())
}
```

**4. Run it** with `cargo run`, and close the ticket from a second terminal:

```bash
docker exec streamgres-pg psql -U postgres -c "UPDATE tickets SET status = 'closed' WHERE id = 1"
```

```text
ticket 1 is open, from Postgres
ticket 1 is open, from Memory
ticket 1 is closed, from Memory
```

Only the first read asked PostgreSQL. The change reached memory by itself.

The library also takes [Diesel](https://diesel.rs) queries, and has a blocking call for code without async. See the [crate documentation](https://docs.rs/streamgres) for both. Its source is on the [`streamlib`](https://github.com/juspay/streamgres/tree/streamlib) branch.

### Sync server

The server speaks the sync protocol of Zero, by Rocicorp. An app using `@rocicorp/zero` 1.9 keeps its client, queries and mutators, and connects to Streamgres in place of zero-cache. Newer Zero clients can't connect yet.

**1. Prepare PostgreSQL.** Set `wal_level = logical` and restart it.

**2. Set the four required settings** in `.env`:

```bash
git clone https://github.com/juspay/streamgres && cd streamgres
cp .env.example .env
```

| Setting | Value |
| --- | --- |
| `STREAMGRES_PG_DSN` | A direct connection that can replicate, and read the tables you serve |
| `STREAMGRES_MASTER_PG_DSN` | The writable primary as a superuser, used to set up at startup |
| `STREAMGRES_QUERY_URL` | Your application server's query endpoint |
| `STREAMGRES_MUTATE_URL` | Your application server's mutate endpoint |

**3. Run it** with Cargo:

```bash
cargo run --release --bin server
```

or with Docker:

```bash
docker build -f docker/server/Dockerfile -t streamgres .
docker run --env-file .env -p 4848:4848 streamgres
```

**4. Point your client at it.** `GET /health` returns `200` once the server is ready.

```ts
const zero = new Zero({
  server: 'http://localhost:4848/sync',
  // your other options stay the same
});
```

Before you go live, read [Deploying Streamgres](docs/deploy.md).

## Performance

**28,000 writes a second, and 99 of 100 changes were in the client within 7 ms of the commit.** That is with 200 clients connected, on two cores of a laptop.

<p align="center">
  <img src="docs/images/latency.svg" alt="99th percentile time from commit to client: 1.0 ms at 1,000 writes a second, 0.7 at 4,000, 2.3 at 8,000, 2.8 at 16,000, 3.3 at 20,000 and 24,000, and 6.9 at 28,000." width="100%">
</p>

| Question | Result |
| --- | --- |
| How many can watch the same thing? | 2,800 viewers of one busy channel, 99% of changes within 60 ms. 3,200 was too many for two cores |
| Do more live queries slow down writes? | Barely. With 100 times more of them, finding the ones a write affects went from 0.9 to 3.7 µs |
| Was every change delivered? | Yes. After each run, every client's copy matched PostgreSQL |

<details>
<summary><b>How this was measured</b></summary>

<br>

- **Machine:** Apple M1 Pro, in one Linux VM. Streamgres had two cores; PostgreSQL 17.12 and the load generator had their own.
- **Load:** each write changed one 1 KB row in its own transaction and reached 2 of the 200 clients, for 120 seconds a run. The viewer test had 100 writes a second.
- **Runs:** five each from 20,000 writes a second and from 2,000 viewers up; one each below that. At 28,000 the 99th percentile ranged from 3.2 to 8.6 ms.
- **Limit:** 28,000 is where PostgreSQL and the writers stopped keeping up in this setup, not Streamgres.
- **Finding affected queries:** one run on an Apple M4 Max, from 100 to 10,000 live queries.
- **Version:** commit [`140f5a7`](https://github.com/juspay/streamgres/commit/140f5a7), December 2026.

A laptop is not a server, so use these numbers to judge the shape, not to compare products. The [load harness](https://github.com/a-guhan/streamgres-bench) is public. To measure the engine on your own machine, run `cargo run --release --bin bench`.

</details>

## How it works

```mermaid
sequenceDiagram
    participant C as Your app
    participant S as Streamgres
    participant P as PostgreSQL
    C->>S: Open a live query
    S->>P: Read its rows once
    P-->>S: Rows
    S-->>C: The result
    loop Every commit
        P-->>S: What changed
        S->>S: Which live queries does this touch?
        S-->>C: Only the rows that changed
    end
```

1. **Read once.** The first time someone opens a query, Streamgres reads its rows. People who open the same query share one result.
2. **Follow every commit.** PostgreSQL already streams its changes to replicas. Streamgres listens to the same stream.
3. **Find who cares.** It looks up the changed values to find the queries they match, without checking every query.
4. **Send the difference.** Each client gets the rows that joined, changed or left its result.

PostgreSQL stays the only source of truth. If Streamgres stops, your data is untouched. [Architecture](docs/architecture.md) covers the engine in depth.

## What works, and what doesn't yet

| | Works | Not yet |
| --- | --- | --- |
| **Filters** | `=`, `!=`, `<`, `>`, `IN`, `IS NULL`, `AND`, `OR` | `LIKE`, JSON operators |
| **Joins** | `INNER`, `LEFT`, `RIGHT`; `EXISTS` on the server | `NOT EXISTS` |
| **Lists** | `ORDER BY`, `LIMIT`, `OFFSET` in the library | |
| **Totals** | `COUNT(*)` in the library | Other totals and `GROUP BY`; any totals on the server |

A query Streamgres can't keep live is refused with the reason. It is never quietly run another way.

**Know this before you rely on the server:**

- **One server, no failover.** Live updates pause while it restarts, then clients sync again from the start. Writes a client had not sent yet are lost.
- **No TLS to PostgreSQL.** Keep both on a trusted network.
- **It needs a superuser connection** for setup, which many managed PostgreSQL services don't give you.

**You may not need Streamgres** if one screen can be ten seconds old (poll, it's simpler), if apps must work offline for days, or if you want reports over whole tables (use an analytics database).

## Documentation

| Read | For |
| --- | --- |
| [Deploying Streamgres](docs/deploy.md) | PostgreSQL setup, sizing, settings, probes and routing |
| [Observability](docs/observability.md) | Metrics, logs and alerts |
| [Architecture](docs/architecture.md) | How the engine finds queries, joins tables and stays consistent |
| [Crate documentation](https://docs.rs/streamgres) | The Rust library's API |
| [`.env.example`](.env.example) | Every server setting, explained |

## Community

- **Ask a question or show what you built** on [Discord](https://discord.gg/BXGjTwPUHh).
- **Report a bug** in [Issues](https://github.com/juspay/streamgres/issues). The query and the write that went wrong help most.
- **Send a change.** [CONTRIBUTING.md](CONTRIBUTING.md) covers setup, tests and where things live.

## License

[Apache-2.0](LICENSE)
