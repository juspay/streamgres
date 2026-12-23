# Changelog

## 0.2.0

### Changed

- Reads come only from memory by default. A read of a query still loading, or of an engine not ready, waits up to 5 seconds and then fails with `Error::NotReady`; a read over a budget fails with the new `Error::Unavailable`. `Config::fallback_to_postgres(true)` sends them to Postgres as before, except a read of a query still loading, which always waits for memory.
- A query settling after a change answers with its rows as they last were exact, instead of going to Postgres.
- A join is planned before it is kept: each side is sized with Postgres's estimates and the smaller side drives, so a join filtered on its joined table reads only the matching rows of its main table instead of all of them. A join whose every plan holds more than 100,000 rows of one table fails with `Error::Unavailable` naming the tables.
- Logs go through the `log` crate instead of straight to stderr, so the application's logger decides which are kept.
- Environment variables no longer change the library: the per-query row limit is 100,000 whatever `STREAMGRES_ROW_LIMIT` says, and `STREAMGRES_MEMORY_TABLES` no longer mirrors tables in memory.
- An unquoted name is read in lower case, as Postgres reads it: `SELECT ID FROM Tickets` works, and never reads a table named `"Tickets"`.
- A publication that leaves out inserts, updates, deletes or truncates fails `start` with `Error::Setup` and the SQL that fixes it, since memory would go stale without an error.
- A table whose deletes would arrive without its primary key is left out with a warning, as one without a primary key is: `REPLICA IDENTITY USING INDEX` on an index that lacks a key column or only `INCLUDE`s it, or a `DEFERRABLE` primary key with the default identity. One such partition leaves out its whole table.
- A `json` value is returned as stored and a `jsonb` number keeps its scale (`2.50`), as Postgres returns them.

### Added

- `Streamgres::on_change`: watch a query and receive its rows once as a snapshot, then only the rows that entered, changed or left, each with its `Key` and the commit `Position` its rows are current as of. Await it for a `Changes` stream, or `spawn` a handler that runs on each event and returns a `Flow`, getting a `Listener` back; from synchronous code, end either with `.wait()`. A subscriber that falls behind gets one merged event, never a queue.
- `on_change` on Diesel queries through `streamgres::diesel::LoadLive`, reading each row as the given type.
- `Status::watches`: each watched query with its subscriptions, their pending changes and handler time.
- `Config::read_wait` (default 5 s): how long a read waits for memory before `Error::NotReady`.
- `Config::max_lag` (default 2 s): how far behind Postgres memory may be and still answer.

### Removed

- The `server` feature and everything behind it: the sync server, its binaries and its Docker image live on the `main` branch. The library itself is unchanged.

## 0.1.2

### Removed

- The deprecated names `Streamgres::load_and_sync`, `streamgres::LoadAndSync` and `streamgres::diesel::LoadAndSync`: use `load_live` and `LoadLive`.

## 0.1.1

### Changed

- The read call is renamed `load_and_sync` → `load_live`: `Streamgres::load_live`, its builder `LoadLive`, and the Diesel adapter's `streamgres::diesel::LoadLive` with `.load_live(&sg)`.

### Deprecated

- `Streamgres::load_and_sync`, `streamgres::LoadAndSync` and `streamgres::diesel::LoadAndSync` still work and forward to the new names, with a deprecation warning. Removed in 0.1.2.

## 0.1.0

- First release.
