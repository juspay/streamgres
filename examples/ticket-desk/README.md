# Ticket desk

A support desk whose every read goes through an embedded Streamgres. Writes go to Postgres through the app's own pool and reach memory through the change feed.

## Run it

From this folder, `examples/ticket-desk`:

```sh
nix run .#desk
```

[services-flake](https://github.com/juspay/services-flake) starts Postgres 17 on 127.0.0.1:54329 with logical replication, the `ticketdesk` database and the `streamgres` publication. Once Postgres is healthy, the desk starts on http://127.0.0.1:8080 and creates its tables and seed data.

- Postgres keeps its data in `.desk-pg/` in the current directory, which is git-ignored here.
- Ctrl-C, or `q` in the terminal UI, stops the desk first, which drops its replication slot, and then Postgres.
- `nix run .#desk -- -t=false` runs without the terminal UI.

To work on the desk with cargo, run Postgres alone and the desk from the checkout:

```sh
nix run .#postgres
nix develop -c cargo run --release
```

`DATABASE_URL` and `DESK_LISTEN` point the desk elsewhere.

## What to try

- Open a queue twice: the first read is answered by Postgres while the query loads, the next ones by memory. Every read shows its badge and time.
- Change a ticket's status: the page says how long memory took to show the write.
- Turn the writer on and watch the queues and the status panel follow Postgres.
- Watch the urgent tickets: `curl localhost:8080/api/urgent` lists the open tickets at priority 3, kept by a listener started with the desk. Create one at priority 3 or close one, and the list follows.
- Follow a queue live: `curl -N localhost:8080/api/orgs/1/queue/changes` sends the open queue once, then one event per change. Closing the connection ends the subscription.
- Run raw SQL with parameters, such as `SELECT id, title FROM tickets WHERE org_id = $1` with `[1]`. Press "Run until memory" to read it again until memory answers, which takes about half a second for a new query. A statement Streamgres cannot answer, such as one with `GROUP BY`, comes back as an `unsupported` error.

## What it uses

| Streamgres | Where |
|---|---|
| `Config::new`, `schemas`, `max_connections`, `max_memory`, `default_ttl`, `start_timeout` | `lib.rs`, `config` |
| `Streamgres::start`, `status`, `shutdown` | `lib.rs` |
| `query.load_live(&sg)` with `.ttl`, `.with_trace`, `.await` and `.wait()` | `reads.rs`; `.wait()` warms the organizations at start |
| `sg.load_live(Sql::new(..).bind(..))`, `Rows`, `Row`, `Column`, `Trace` | `reads.rs`, `raw` |
| `Ttl::Forever`, `Ttl::Immediate`, a `Duration` ttl | `reads.rs` |
| `Error` variants, from Diesel errors too | `reads.rs`, `kind` |
| `query.on_change(&sg)` with `.name`, `.spawn` and `Flow`; keys set state | `live.rs`, `watch_urgent` |
| A `Changes` stream owned by a request, as server-sent events | `live.rs`, `queue_changes` and `sse` |
| `Status::watches` | `lib.rs`, `status` |

## Test

With `nix run .#postgres` up, create a disposable database once, then run the test. It creates the publication itself and resets the desk's tables.

```sh
nix develop -c psql -h 127.0.0.1 -p 54329 -U postgres -c "CREATE DATABASE ticketdesk_tests"
TICKETDESK_TEST_DSN=postgresql://postgres@127.0.0.1:54329/ticketdesk_tests cargo test -p ticket-desk
```
