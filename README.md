<p align="center">
  <img src="docs/images/streamgres.svg" alt="Streamgres" width="100%">
</p>

<p align="center">
  <a href="#quick-start"><b>Quick start</b></a> &nbsp;·&nbsp;
  <a href="#performance"><b>Performance</b></a> &nbsp;·&nbsp;
  <a href="#who-can-see-what"><b>Access</b></a> &nbsp;·&nbsp;
  <a href="#what-works-and-what-doesnt-yet"><b>What works</b></a> &nbsp;·&nbsp;
  <a href="#documentation"><b>Docs</b></a> &nbsp;·&nbsp;
  <a href="https://discord.gg/BXGjTwPUHh"><b>Discord</b></a>
</p>

<p align="center">
  <a href="https://crates.io/crates/streamgres"><img alt="Version on crates.io" src="https://img.shields.io/crates/v/streamgres?color=111110&labelColor=ff6a13"></a>
  <a href="LICENSE"><img alt="Apache-2.0 license" src="https://img.shields.io/badge/license-Apache--2.0-111110?labelColor=ff6a13"></a>
  <a href="https://discord.gg/BXGjTwPUHh"><img alt="Join the Discord" src="https://img.shields.io/badge/discord-join-111110?labelColor=ff6a13"></a>
</p>

**Streamgres is a live query and sync engine for PostgreSQL.** Ask a question once, and the answer stays up to date: when a row changes, every screen showing it changes too. There is no polling and no cache to clear.

It works with the PostgreSQL you already have, and it runs in production in [Xyne Spaces](https://xyne.ai).

## One write, only the screens that need it

An airport has four live queries open, and flight 214 moves to another gate:

<p align="center">
  <img src="docs/images/one-write.svg" alt="One UPDATE moves flight 214 from gate B7 to B3. The departures board, the passenger's phone and gate B7 change. Gate C2 stays the same." width="100%">
</p>

The departures board, the passenger's phone and gate B7 change. Gate C2 isn't showing that flight, so nothing is sent to it.

## What you get

- **Live filters, joins and sorted lists,** kept up to date as rows change.
- **Writes from anywhere:** your app, `psql`, a cron job or another service.
- **Only the difference** sent to each screen, not the whole result.
- **Repeat reads from memory** in the Rust library.
- **PostgreSQL stays in charge.** If Streamgres stops, your data is untouched.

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
| **You need** | Rust 1.88+ and PostgreSQL | PostgreSQL, and an app that uses [Zero](https://zero.rocicorp.dev) 1.9 |
| **Get it** | [`streamgres`](https://crates.io/crates/streamgres) on crates.io | A Docker image, or this repository |
| **Status** | 0.1.2, an early release | No numbered releases yet; the `main` image follows this branch |

Both are tested on PostgreSQL 17.

**Just curious?** This runs the engine on a small example and shows which queries each write reaches. It needs only Rust, not a database:

```bash
git clone https://github.com/juspay/streamgres && cd streamgres
cargo run --bin streamgres
```

### Rust library

**1. Start a PostgreSQL to try it on,** with logical replication turned on:

```bash
docker run -d --name streamgres-pg -p 127.0.0.1:5432:5432 \
  -e POSTGRES_PASSWORD=postgres postgres:17 -c wal_level=logical
```

Give it a few seconds to start, then add a table and publish its changes:

```bash
docker exec -i streamgres-pg psql -U postgres <<'SQL'
CREATE TABLE flights (id bigint PRIMARY KEY, city text, gate text);
INSERT INTO flights VALUES (214, 'Oslo', 'B7'), (219, 'Lima', 'C2');
CREATE PUBLICATION streamgres FOR TABLE flights;
SQL
```

**2. Create a project:**

```bash
cargo new live-flights && cd live-flights
cargo add streamgres@0.1.2
cargo add tokio --features full
```

**3. Read a query each time you press Enter,** in `src/main.rs`:

```rust
use streamgres::{Config, Sql, Streamgres};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = "postgres://postgres:postgres@localhost:5432/postgres";
    let sg = Streamgres::start(Config::new(url)).await?;

    for _ in std::io::stdin().lines() {
        let query = Sql::new("SELECT gate FROM flights WHERE id = $1").bind(214i64);
        let (rows, trace) = sg.load_live(query).with_trace().await;
        for row in rows?.iter() {
            let gate = std::str::from_utf8(row.bytes(0).unwrap_or_default())?;
            println!("gate {gate}, from {:?}", trace.served);
        }
    }
    sg.shutdown().await;
    Ok(())
}
```

**4. Run it** with `cargo run` and press Enter twice. Then move the flight from a second terminal, and press Enter again:

```bash
docker exec streamgres-pg psql -U postgres -c "UPDATE flights SET gate = 'B3' WHERE id = 214"
```

```text
gate B7, from Postgres
gate B7, from Memory
gate B3, from Memory
```

Only the first read asked PostgreSQL. The change reached memory by itself. Version 0.1.2 has no callback for changes: your code reads when it needs the answer. To push changes to screens, use the server.

The library also takes [Diesel](https://diesel.rs) queries, and has a blocking call for code without async. See the [crate documentation](https://docs.rs/streamgres) for both. Its source is on the [`streamlib`](https://github.com/juspay/streamgres/tree/streamlib) branch.

### Sync server

The server speaks the sync protocol of Zero, by Rocicorp. An app using `@rocicorp/zero` 1.9 keeps its client, queries and mutators, and connects to Streamgres in place of zero-cache. Newer Zero clients can't connect yet.

**1. Prepare PostgreSQL.** Set `wal_level = logical` and restart it.

**2. Write a `.env` file** with your own addresses:

```bash
# A direct connection that can replicate, and read the tables you serve
STREAMGRES_PG_DSN=postgresql://postgres:postgres@host.docker.internal:5432/postgres
# The writable primary as a superuser, used to set up at startup
STREAMGRES_MASTER_PG_DSN=postgresql://postgres:postgres@host.docker.internal:5432/postgres
# Your application server's Zero endpoints
STREAMGRES_QUERY_URL=http://host.docker.internal:3000/api/zero/query
STREAMGRES_MUTATE_URL=http://host.docker.internal:3000/api/zero/mutate
STREAMGRES_BASE_PATH=/sync
```

`host.docker.internal` is your own machine, seen from inside Docker. On Linux it can't reach a database that listens only on `127.0.0.1`, like the one in the library steps: use `localhost` in `.env` and add `--network host` to the command below.

**3. Run it:**

```bash
docker run --platform linux/amd64 --env-file .env -p 4848:4848 \
  --add-host host.docker.internal:host-gateway ghcr.io/juspay/streamgres:main
```

The image is built for Intel and AMD, so an Apple Silicon Mac emulates it. To run it natively, clone this repository, put `.env` in it with `localhost` as the host, and use `cargo run --release --bin server`.

**4. Point your client at it.** `GET /health` returns `200` once the server is ready.

```ts
const zero = new Zero({
  server: 'http://localhost:4848/sync',
  // your other options stay the same
});
```

Before you go live, read [Deploying Streamgres](docs/deploy.md), and pin the image to a commit's tag instead of `main`.

## Who can see what

**With the server, your application decides.**

- **Signing in.** Your application server confirms who each connection belongs to. If it doesn't, the connection is refused.
- **Reading.** A browser asks for a query by name. Your application server answers with the query that user may run.
- **Writing.** Every write goes through your application server.

Put the access rule inside the query, such as "teams this user belongs to". When someone leaves the team, its rows leave their screen too.

**What it won't do for you:**

- **Hide a column.** Every column of a row that reaches a browser is sent. Keep private columns in a separate table that no query returns.
- **Apply PostgreSQL's row-level security.** Streamgres reads with one database user, not one per person.

**With the library,** queries run inside your service, so your code decides, and only the columns you select come back.

## Performance

**One CPU core keeps up with 22,500 writes a second.** Half the changes reached the client within 2.1 ms of the commit, and 99 of 100 within 13 ms. At 30,000, five of six runs could not keep up.

<p align="center">
  <img src="docs/images/latency.svg" alt="99th percentile time from commit to client on one core: 7 ms at 5,000 and 10,000 writes a second, 8 at 20,000, 13 at 22,500, 14 at 25,000 and 27,500, and 146 at 30,000." width="100%">
</p>

| Question | Result |
| --- | --- |
| How many clients can one core serve? | 300 that each receive all 2,000 writes a second, 99% of changes within 20 ms. That is the most tested, and the core was full |
| What does a second core add? | 28,000 writes a second, 99% within 7 ms. PostgreSQL and the writers gave out before Streamgres did |
| How many can watch the same thing? | 2,800 viewers of one busy channel on two cores, 99% within 60 ms. 3,200 was too many |
| Do more live queries slow down writes? | A little. From 100 to 10,000 live queries, finding the ones a write affects went from 0.9 to 3.7 µs |

<details>
<summary><b>How this was measured</b></summary>

<br>

- **Machine:** a Mac (an Apple M1 Pro for the two-core tests), in one 8-core Linux VM. Streamgres, PostgreSQL 17 and the load generator each had their own cores.
- **Load:** each write changed one 1 KB row in its own transaction and reached 2 of 200 clients, for 120 seconds a run. The 300 clients shared one channel, about half with a query of their own.
- **Kept up:** the 99th percentile did not grow during the run, and every change arrived. After each run, every client's copy is compared with PostgreSQL.
- **Runs that kept up on one core:** every run up to 22,500 writes a second, 8 of 11 at 25,000, 5 of 6 at 27,500 and 1 of 6 at 30,000. The figures are medians.
- **One core and two are different setups.** The one-core tests ran PostgreSQL with `synchronous_commit=off`, which starts the clock earlier, so don't compare their latencies.
- **Finding affected queries:** one run on an Apple M4 Max.
- **Version:** commit [`140f5a7`](https://github.com/juspay/streamgres/commit/140f5a7), December 2026.

A Mac is not a server, so use these numbers to judge the shape, not to compare products. The test code is public: [one core](https://github.com/juspay/streamgres/tree/a2714ab/benchmark), and [two cores and up](https://github.com/a-guhan/streamgres-bench). To measure the engine on your own machine, run `cargo run --release --bin bench`.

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

People who open the same query share one result. When a write commits, Streamgres looks up the changed values to find the queries they match, without checking every query.

[Architecture](docs/architecture.md) covers the engine in depth.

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
