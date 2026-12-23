//! The library against a live Postgres: `load_live` answers from
//! memory once a query is kept, follows writes, falls back for what the
//! engine cannot answer, and cleans up on shutdown.
//!
//! Set `STREAMGRES_PG_DSN` (a database with `wal_level = logical` and a
//! user that may create publications and slots); without
//! it every test here is skipped.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::time::{Duration, Instant};

use streamgres::{Config, Error, Rows, Served, SessionError, Sql, Streamgres, Ttl};

fn dsn() -> Option<String> {
    support::pg_dsn("live library scenario")
}

/// A connection for the test's own writes.
async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

/// Setups and cleanups run one at a time, so concurrent DDL cannot deadlock on its locks.
static SETUP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Creates the `streamgres` publication every test shares, when it is missing.
const PUBLICATION: &str = "DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;";

/// A fresh schema with `tables`, added to the shared publication.
async fn prepare(dsn: &str, schema: &str, tables: &str) {
    let _setup = SETUP.lock().await;
    let client = admin(dsn).await;
    client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE;
             CREATE SCHEMA {schema};
             {tables}
             {PUBLICATION}
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA {schema};"
        ))
        .await
        .expect("prepare");
}

/// Streamgres on the tables of `schema`.
async fn start(dsn: &str, schema: &str) -> Streamgres {
    Streamgres::start(Config::new(dsn).schemas([schema]))
        .await
        .expect("start")
}

/// A bind value over the evaluation budget: memory will not answer a read carrying it.
fn oversized() -> String {
    "x".repeat(2 << 20)
}

/// A connection holding an exclusive lock on `table` until it rolls back, so every read of the table waits.
async fn lock(dsn: &str, table: &str) -> tokio_postgres::Client {
    let client = admin(dsn).await;
    client
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE;"
        ))
        .await
        .expect("lock");
    client
}

/// Runs schema changes under the same lock as [`prepare`] and [`clean`].
async fn ddl(dsn: &str, sql: &str) {
    let _setup = SETUP.lock().await;
    admin(dsn).await.batch_execute(sql).await.expect(sql);
}

async fn clean(dsn: &str, schema: &str) {
    let _setup = SETUP.lock().await;
    admin(dsn)
        .await
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE;"))
        .await
        .expect("clean up");
}

fn int8(rows: &Rows, row: usize, column: usize) -> Option<i64> {
    rows.row(row)?
        .bytes(column)
        .map(|bytes| i64::from_be_bytes(bytes.try_into().unwrap()))
}

fn text(rows: &Rows, row: usize, column: usize) -> Option<String> {
    rows.row(row)?
        .bytes(column)
        .map(|bytes| String::from_utf8(bytes.to_vec()).unwrap())
}

/// Reads `sql` until memory answers it, for at most ten seconds: a new
/// query's reads go to the fallback while it loads.
async fn until_memory(lib: &Streamgres, sql: &Sql) -> Rows {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (rows, trace) = lib.load_live(sql.clone()).with_trace().await;
        if trace.served == Served::Memory {
            return rows.expect("a read from memory");
        }
        assert!(
            Instant::now() < deadline,
            "never answered from memory: {trace}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Reads until `done` holds for the rows, for at most ten seconds.
async fn eventually(lib: &Streamgres, sql: &Sql, done: impl Fn(&Rows) -> bool) -> Rows {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let rows = lib.load_live(sql.clone()).await.expect("read");
        if done(&rows) {
            return rows;
        }
        assert!(Instant::now() < deadline, "the rows never got there");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_is_loaded_kept_current_and_answered_from_memory() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_live",
        "CREATE TABLE lib_live.merchants (id int8 PRIMARY KEY, name text NOT NULL, region text);
         CREATE TABLE lib_live.payments (id int8 PRIMARY KEY, merchant_id int8 NOT NULL,
             status text NOT NULL, amount numeric(12, 2) NOT NULL);
         INSERT INTO lib_live.merchants VALUES (1, 'acme', 'in'), (2, 'globex', 'us');
         INSERT INTO lib_live.payments VALUES (10, 1, 'success', 5.00), (11, 1, 'pending', 7.50),
             (12, 2, 'success', 1.25);",
    )
    .await;
    let lib = start(&dsn, "lib_live").await;

    let by_merchant = Sql::new(
        r#"SELECT "payments"."id", "payments"."status" FROM "lib_live"."payments" WHERE "payments"."merchant_id" = $1 ORDER BY "payments"."id""#,
    )
    .bind(1i64);
    let rows = lib
        .load_live(by_merchant.clone())
        .await
        .expect("first read");
    assert_eq!(rows.len(), 2);
    assert_eq!(
        lib.status().fallbacks,
        0,
        "the first read waits for the query to load, never Postgres"
    );
    let rows = until_memory(&lib, &by_merchant).await;
    assert_eq!(rows.columns()[0].name(), "id");
    assert_eq!(
        (int8(&rows, 0, 0), text(&rows, 0, 1)),
        (Some(10), Some("success".into()))
    );
    let answered = lib.status().memory_hits;
    lib.load_live(by_merchant.clone())
        .await
        .expect("a later read");
    assert!(lib.status().memory_hits > answered, "a later read is a hit");

    let client = admin(&dsn).await;
    client
        .batch_execute(
            "UPDATE lib_live.payments SET status = 'success' WHERE id = 11;
             INSERT INTO lib_live.payments VALUES (13, 1, 'failed', 2.00);",
        )
        .await
        .expect("write");
    let rows = eventually(&lib, &by_merchant, |rows| rows.len() == 3).await;
    assert_eq!(
        text(&rows, 1, 1),
        Some("success".into()),
        "the update arrived"
    );
    assert_eq!(int8(&rows, 2, 0), Some(13), "the insert arrived");

    let joined = Sql::new(
        r#"SELECT "payments"."id", "merchants"."name" FROM "lib_live"."payments" INNER JOIN "lib_live"."merchants" ON "merchants"."id" = "payments"."merchant_id" WHERE "merchants"."region" = $1 ORDER BY "payments"."id""#,
    )
    .bind("us");
    lib.load_live(joined.clone())
        .ttl(Ttl::Forever)
        .await
        .expect("join");
    let rows = until_memory(&lib, &joined).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (int8(&rows, 0, 0), text(&rows, 0, 1)),
        (Some(12), Some("globex".into()))
    );

    let amounts = Sql::new(
        r#"SELECT "payments"."amount" FROM "lib_live"."payments" WHERE "payments"."id" = $1"#,
    )
    .bind(10i64);
    let (rows, trace) = lib.load_live(amounts).with_trace().await;
    let rows = rows.expect("numeric read");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows.columns()[0].type_oid(), 1700, "Postgres's own numeric");
    assert_eq!(
        trace.served,
        Served::Memory,
        "a numeric column is held exactly: {trace}"
    );
    assert_eq!(
        lib.status().fallbacks,
        0,
        "no read of this test reached Postgres"
    );

    // Other tests in this file run their own engines on the same server.
    let instance = lib.status().slot;
    let slots = || async {
        admin(&dsn)
            .await
            .query_one(
                "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1",
                &[&instance],
            )
            .await
            .unwrap()
            .get::<_, i64>(0)
    };
    assert_eq!(slots().await, 1, "the engine streams from one slot");
    lib.shutdown().await;
    assert_eq!(slots().await, 0, "shutting down drops it");
    clean(&dsn, "lib_live").await;
}

/// A changed table restarts the engine at its next write, and its kept queries load again unread unless the new schema cannot answer them.
#[tokio::test(flavor = "multi_thread")]
async fn a_schema_change_restarts_the_engine_and_loads_its_queries_again() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_schema",
        "CREATE TABLE lib_schema.t (id bigint PRIMARY KEY, name text NOT NULL, note text);
         INSERT INTO lib_schema.t VALUES (1, 'a', 'x'), (2, 'b', 'y');",
    )
    .await;
    let lib = start(&dsn, "lib_schema").await;
    let names = Sql::new("SELECT id, name FROM lib_schema.t ORDER BY id");
    let notes = Sql::new("SELECT id, note FROM lib_schema.t ORDER BY id");
    until_memory(&lib, &names).await;
    until_memory(&lib, &notes).await;
    let restarts = lib.status().restarts;
    ddl(
        &dsn,
        "ALTER TABLE lib_schema.t ADD COLUMN tags text NOT NULL DEFAULT '';
         ALTER TABLE lib_schema.t DROP COLUMN note;
         INSERT INTO lib_schema.t (id, name) VALUES (3, 'c');",
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(15);
    while lib.status().restarts == restarts || !lib.status().running {
        assert!(Instant::now() < deadline, "the engine never restarted");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The kept query loads again on its own; give it time before its first read after the restart.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (rows, trace) = lib.load_live(names.clone()).with_trace().await;
    assert_eq!(trace.served, Served::Memory, "{trace}");
    let rows = rows.expect("names");
    assert_eq!(rows.len(), 3);
    assert_eq!(text(&rows, 2, 1).as_deref(), Some("c"));
    let (read, trace) = lib.load_live(notes).with_trace().await;
    assert!(matches!(read, Err(Error::Unsupported(_))), "{read:?}");
    assert_eq!(trace.served, Served::Unsupported);
    lib.shutdown().await;
    clean(&dsn, "lib_schema").await;
}

/// A bind value cannot break out of the SQL Streamgres writes for a load, even with `standard_conforming_strings` off.
#[tokio::test(flavor = "multi_thread")]
async fn bind_values_cannot_inject_sql_whatever_the_string_settings() {
    let Some(dsn) = dsn() else { return };
    let database = "streamgres_scs_off";
    let server = admin(&dsn).await;
    drop_database(&server, database).await;
    // Each on its own: a database is not created or dropped inside a transaction.
    for statement in [
        format!("CREATE DATABASE {database}"),
        format!("ALTER DATABASE {database} SET standard_conforming_strings = off"),
    ] {
        server.batch_execute(&statement).await.expect(&statement);
    }
    let (path, query) = dsn
        .split_once('?')
        .map_or((dsn.as_str(), ""), |(path, query)| (path, query));
    let base = path.rsplit_once('/').map_or(path, |(base, _)| base);
    let separator = if query.is_empty() { "" } else { "?" };
    let off = format!("{base}/{database}{separator}{query}");
    admin(&off)
        .await
        .batch_execute(
            r"CREATE TABLE t (id bigint PRIMARY KEY, name text NOT NULL);
              INSERT INTO t VALUES (1, E'a\\b'), (2, E'it''s \\ fine');
              CREATE TABLE victim (id bigint PRIMARY KEY);
              CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA public;",
        )
        .await
        .expect("prepare");
    let lib = Streamgres::start(Config::new(&off)).await.expect("start");

    let attack = Sql::new("SELECT id FROM t WHERE name = $1")
        .bind(r"x\')) LIMIT 1; COMMIT; DROP TABLE victim; --");
    let rows = until_memory(&lib, &attack).await;
    assert!(rows.is_empty(), "the payload matched no row");
    let victim: Option<String> = admin(&off)
        .await
        .query_one("SELECT to_regclass('victim')::text", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(victim.as_deref(), Some("victim"), "the payload ran as SQL");

    // Backslashes and quotes in a value still match the rows that hold them.
    for (name, id) in [(r"a\b", 1), (r"it's \ fine", 2)] {
        let rows = until_memory(
            &lib,
            &Sql::new("SELECT id FROM t WHERE name = $1").bind(name),
        )
        .await;
        assert_eq!((rows.len(), int8(&rows, 0, 0)), (1, Some(id)), "{name}");
    }

    lib.shutdown().await;
    drop_database(&server, database).await;
}

/// Drops `database` once its replication slots are gone; a slot is still active for a moment after shutdown.
async fn drop_database(server: &tokio_postgres::Client, database: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        server
            .execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE database = $1 AND NOT active",
                &[&database],
            )
            .await
            .expect("drop its slots");
        match server
            .batch_execute(&format!("DROP DATABASE IF EXISTS {database} WITH (FORCE)"))
            .await
        {
            Ok(()) => return,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await
            }
            Err(error) => panic!("dropping {database}: {error}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_immediate_ttl_frees_the_query() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_ttl",
        "CREATE TABLE lib_ttl.flags (id int8 PRIMARY KEY, name text NOT NULL);
         INSERT INTO lib_ttl.flags VALUES (1, 'beta');",
    )
    .await;
    let lib = start(&dsn, "lib_ttl").await;
    let flags = Sql::new(r#"SELECT "flags"."id", "flags"."name" FROM "lib_ttl"."flags""#);
    let deadline = Instant::now() + Duration::from_secs(10);
    let rows = loop {
        let (rows, trace) = lib
            .load_live(flags.clone())
            .ttl(Ttl::Immediate)
            .with_trace()
            .await;
        if trace.served == Served::Memory {
            break rows.expect("a read from memory");
        }
        assert!(Instant::now() < deadline, "the query never loaded: {trace}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(text(&rows, 0, 1), Some("beta".into()));
    let deadline = Instant::now() + Duration::from_secs(5);
    while lib.status().queries > 0 {
        assert!(Instant::now() < deadline, "the query was never freed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    lib.shutdown().await;
    clean(&dsn, "lib_ttl").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_are_traced_and_counted_in_the_status() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_inspect",
        "CREATE TABLE lib_inspect.rates (id int8 PRIMARY KEY, code text NOT NULL, rate timestamptz);
         INSERT INTO lib_inspect.rates VALUES (1, 'inr', '2026-01-01 00:00:00+00'), (2, 'usd', '2026-01-02 00:00:00+00');",
    )
    .await;
    let lib = start(&dsn, "lib_inspect").await;
    let codes = Sql::new(
        r#"SELECT "rates"."id", "rates"."code" FROM "lib_inspect"."rates" ORDER BY "rates"."id""#,
    );
    let (rows, trace) = lib.load_live(codes.clone()).with_trace().await;
    assert_eq!(rows.expect("read").len(), 2);
    assert_eq!(
        trace.served,
        Served::Memory,
        "the first read waits for the rows: {trace}"
    );
    assert_eq!(trace.rows, 2);
    let large =
        Sql::new(r#"SELECT "rates"."id" FROM "lib_inspect"."rates" WHERE "rates"."code" <> $1"#)
            .bind(oversized());
    let (rows, trace) = lib.load_live(large).with_trace().await;
    assert!(
        matches!(rows, Err(Error::Unavailable(_))),
        "memory will not answer it, and Postgres is not allowed"
    );
    assert_eq!(trace.served, Served::Failed, "{trace}");
    assert!(
        trace
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("bind values exceed")),
        "{trace}"
    );
    let (_, trace) = lib.load_live(codes.clone()).with_trace().await;
    assert_eq!(trace.served, Served::Memory, "{trace}");
    assert!(trace.reason.is_none(), "{trace}");
    assert!(trace.lag.is_some(), "{trace:?}");

    let status = lib.status();
    assert!(status.running);
    assert!(status.slot.is_some());
    assert!(status.queries >= 1 && status.memory_bytes > 0, "{status:?}");
    assert!(
        status.memory_hits >= 2 && status.fallbacks == 0,
        "{status:?}"
    );

    lib.shutdown().await;
    clean(&dsn, "lib_inspect").await;
}

/// One subscription can share rows across orderings without sharing the
/// resulting order. A local hit must also apply its retention request.
#[tokio::test(flavor = "current_thread")]
async fn output_order_and_local_retention_follow_each_read() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_reuse",
        "CREATE TABLE lib_reuse.parents (id bigint PRIMARY KEY);
         CREATE TABLE lib_reuse.children (id bigint PRIMARY KEY, parent_id bigint);
         INSERT INTO lib_reuse.parents VALUES (1), (2);
         INSERT INTO lib_reuse.children VALUES (10,1), (20,1), (15,2);",
    )
    .await;
    let lib = start(&dsn, "lib_reuse").await;
    let query = |order: &str| {
        Sql::new(format!(
            "SELECT parents.id, children.id FROM lib_reuse.parents JOIN lib_reuse.children ON children.parent_id=parents.id ORDER BY {order}"
        ))
    };
    for (order, expected) in [
        ("children.id ASC", vec![10, 15, 20]),
        ("children.id DESC", vec![20, 15, 10]),
        ("children.id ASC", vec![10, 15, 20]),
        ("parents.id ASC, children.id DESC", vec![20, 10, 15]),
        ("children.id DESC, parents.id ASC", vec![20, 15, 10]),
    ] {
        let rows = until_memory(&lib, &query(order)).await;
        let ids: Vec<_> = (0..rows.len())
            .map(|row| int8(&rows, row, 1).unwrap())
            .collect();
        assert_eq!(ids, expected, "{order}");
    }
    let point = Sql::new("SELECT id FROM lib_reuse.parents WHERE id=1");
    until_memory(&lib, &point).await;
    // Install the local answer, then upgrade its ttl without yielding to
    // the supervisor (which would invalidate the thread-local lease).
    lib.load_live(point.clone())
        .await
        .expect("warm local answer");
    let (_, trace) = lib
        .load_live(point.clone())
        .ttl(Ttl::Forever)
        .with_trace()
        .await;
    assert_eq!(trace.served, Served::Memory);
    for sql in [
        "SELECT *, 42 AS extra FROM lib_reuse.parents",
        "SELECT COUNT(*), 42 AS extra FROM lib_reuse.parents",
    ] {
        let (rows, trace) = lib.load_live(Sql::new(sql)).with_trace().await;
        assert_eq!(trace.served, Served::Unsupported, "{trace}");
        assert!(
            matches!(rows, Err(Error::Unsupported(_))),
            "an unsupported projection is an error by default"
        );
    }
    lib.shutdown().await;
    clean(&dsn, "lib_reuse").await;
}

/// Dropping the caller cannot release a fallback turn while its read is still running on Postgres; once it ends, the turn is free.
#[tokio::test(flavor = "multi_thread")]
async fn cancelled_fallback_keeps_its_concurrency_permit() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_cancel",
        "CREATE TABLE lib_cancel.t (id bigint PRIMARY KEY, name text);",
    )
    .await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas(["lib_cancel"])
            .fallback_to_postgres(true),
    )
    .await
    .expect("start");
    let held = lock(&dsn, "lib_cancel.t").await;
    // A read with an oversized bind goes to Postgres, where the lock holds it; eight of them take every fallback turn.
    let fallback = |id: i64| {
        Sql::new("SELECT id FROM lib_cancel.t WHERE id = $1 AND name <> $2")
            .bind(id)
            .bind(oversized())
    };
    for id in 0..8 {
        let read = lib.load_live(fallback(id));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), read)
                .await
                .is_err()
        );
    }
    let busy = lib.load_live(fallback(99)).await;
    assert!(
        matches!(busy, Err(Error::Busy)),
        "a cancelled read's origin task still owns its turn: {busy:?}"
    );
    held.batch_execute("ROLLBACK").await.expect("unlock");
    assert_eq!(
        lib.load_live(fallback(99))
            .await
            .expect("turn returned")
            .len(),
        0
    );
    lib.shutdown().await;
    clean(&dsn, "lib_cancel").await;
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_last_handle_cleans_up_its_slot_in_background() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_drop",
        "CREATE TABLE lib_drop.flags (id int8 PRIMARY KEY);",
    )
    .await;
    let lib = start(&dsn, "lib_drop").await;
    let slot = lib.status().slot.expect("running slot");
    drop(lib);
    let client = admin(&dsn).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let exists: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
                    &[&slot],
                )
                .await
                .expect("find slot")
                .get(0);
            if !exists {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("background cleanup drops slot");
    clean(&dsn, "lib_drop").await;
}

/// RLS changes admission even when the table shape stays unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn row_security_is_excluded_and_enabling_it_invalidates_memory() {
    let Some(dsn) = dsn() else { return };
    prepare(&dsn, "lib_rls", "CREATE TABLE lib_rls.t (id bigint PRIMARY KEY, tenant bigint); INSERT INTO lib_rls.t VALUES (1,1);").await;
    let lib = start(&dsn, "lib_rls").await;
    let sql = Sql::new("SELECT id FROM lib_rls.t");
    until_memory(&lib, &sql).await;
    ddl(
        &dsn,
        "ALTER TABLE lib_rls.t ENABLE ROW LEVEL SECURITY; CREATE POLICY tenant ON lib_rls.t USING (tenant=1);",
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (result, trace) = lib.load_live(sql.clone()).with_trace().await;
        if matches!(result, Err(Error::Unsupported(_))) {
            assert_eq!(trace.served, Served::Unsupported);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "RLS admission was not invalidated: {trace}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    lib.shutdown().await;
    let lib = start(&dsn, "lib_rls").await;
    assert!(matches!(
        lib.load_live(sql).await,
        Err(Error::Unsupported(_))
    ));
    lib.shutdown().await;
    clean(&dsn, "lib_rls").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_policy_does_not_depend_on_engine_readiness() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_unready",
        "CREATE TABLE lib_unready.t (id bigint PRIMARY KEY);",
    )
    .await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas(["lib_unready"])
            .start_timeout(Duration::ZERO),
    )
    .await
    .expect("a start that does not wait for the engine");
    let (result, trace) = lib
        .load_live(Sql::new("SELECT 42 AS value"))
        .with_trace()
        .await;
    assert!(matches!(result, Err(Error::Unsupported(_))));
    assert_eq!(trace.served, Served::Unsupported);
    assert_eq!(lib.status().fallbacks, 0);
    lib.shutdown().await;
    clean(&dsn, "lib_unready").await;
}

/// A read waits for an engine that is not ready only as long as `read_wait` allows.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_waits_no_longer_than_its_read_wait() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_wait",
        "CREATE TABLE lib_wait.t (id bigint PRIMARY KEY);",
    )
    .await;
    // A start timeout of zero keeps the engine from starting, so every read waits.
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas(["lib_wait"])
            .start_timeout(Duration::ZERO)
            .read_wait(Duration::from_millis(300)),
    )
    .await
    .expect("a start that does not wait for the engine");
    let (read, trace) = lib
        .load_live(Sql::new("SELECT id FROM lib_wait.t"))
        .with_trace()
        .await;
    assert!(matches!(read, Err(Error::NotReady(_))), "{read:?}");
    assert!(
        trace.took >= Duration::from_millis(300),
        "it waited: {trace}"
    );
    assert!(
        trace.took < Duration::from_secs(3),
        "no longer than the read wait: {trace}"
    );
    lib.shutdown().await;
    clean(&dsn, "lib_wait").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_loading_read_never_falls_back_even_when_fallback_is_enabled() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_loading",
        "CREATE TABLE lib_loading.t (id bigint PRIMARY KEY);",
    )
    .await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas(["lib_loading"])
            .fallback_to_postgres(true)
            .read_wait(Duration::from_millis(100)),
    )
    .await
    .expect("start");
    let held = lock(&dsn, "lib_loading.t").await;
    let reader = lib.clone();
    let reading = tokio::spawn(async move {
        reader
            .load_live(Sql::new("SELECT id FROM lib_loading.t"))
            .with_trace()
            .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    held.batch_execute("ROLLBACK").await.expect("unlock");
    let (read, trace) = reading.await.expect("read task");
    assert!(matches!(read, Err(Error::NotReady(_))), "{read:?}");
    assert_eq!(trace.served, Served::Failed);
    assert_eq!(
        (lib.status().fallbacks, lib.status().fallback_errors),
        (0, 0)
    );
    lib.shutdown().await;
    clean(&dsn, "lib_loading").await;
}

/// Without the fallback nothing can answer a read after shutdown, so it fails at once rather than after its read wait.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_after_shutdown_fails_at_once() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_stopped_read",
        "CREATE TABLE lib_stopped_read.t (id bigint PRIMARY KEY);",
    )
    .await;
    let lib = start(&dsn, "lib_stopped_read").await;
    let sql = Sql::new("SELECT id FROM lib_stopped_read.t");
    until_memory(&lib, &sql).await;
    lib.shutdown().await;
    let (read, trace) = lib.load_live(sql).with_trace().await;
    assert!(matches!(read, Err(Error::NotReady(_))), "{read:?}");
    assert_eq!(trace.served, Served::Failed);
    assert!(trace.took < Duration::from_secs(1), "{trace}");
    clean(&dsn, "lib_stopped_read").await;
}

/// A publication that leaves out a schema's table fails `start()` with the SQL to fix it; an engine not ready in time still starts, and a read waits for it, then fails rather than going to Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn startup_refuses_a_partial_publication_and_does_not_wait_for_readiness() {
    let Some(dsn) = dsn() else { return };
    {
        let _setup = SETUP.lock().await;
        admin(&dsn)
            .await
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS lib_ready CASCADE;
                 CREATE SCHEMA lib_ready;
                 CREATE TABLE lib_ready.t (id bigint PRIMARY KEY);
                 {PUBLICATION}"
            ))
            .await
            .expect("prepare");
    }
    let partial = Streamgres::start(Config::new(&dsn).schemas(["lib_ready"])).await;
    assert!(
        matches!(&partial, Err(Error::Setup(reason)) if reason.contains("lib_ready.t") && reason.contains("ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA lib_ready")),
        "{:?}",
        partial.err()
    );
    ddl(
        &dsn,
        "ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA lib_ready;",
    )
    .await;
    let config = Config::new(&dsn).schemas(["lib_ready"]);
    let unready = Streamgres::start(config.clone().start_timeout(Duration::ZERO))
        .await
        .expect("a start that does not wait for the engine");
    let (read, trace) = unready
        .load_live(Sql::new("SELECT id FROM lib_ready.t"))
        .with_trace()
        .await;
    // A start timeout of zero also keeps the engine from starting, so the read waits for it and fails.
    assert!(matches!(read, Err(Error::NotReady(_))), "{read:?}");
    assert_eq!(trace.served, Served::Failed, "{trace}");
    assert!(
        trace.took >= Duration::from_secs(5),
        "the read waited for the engine: {trace}"
    );
    unready.shutdown().await;
    let lib = Streamgres::start(config)
        .await
        .expect("ready within the default timeout");
    assert!(lib.status().running);
    lib.shutdown().await;
    clean(&dsn, "lib_ready").await;
}

/// A read cancelled while it waits for a fallback turn never takes one later.
#[tokio::test(flavor = "multi_thread")]
async fn cancelled_queued_fallback_never_executes() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_queue",
        "CREATE TABLE lib_queue.t (id bigint PRIMARY KEY);
         CREATE TABLE lib_queue.u (id bigint PRIMARY KEY);
         CREATE TABLE lib_queue.v (id bigint PRIMARY KEY);",
    )
    .await;
    let lib = start(&dsn, "lib_queue").await;
    let held = lock(&dsn, "lib_queue.t").await;
    let occupied: Vec<_> = (0..8)
        .map(|id| {
            let lib = lib.clone();
            tokio::spawn(async move {
                lib.load_live(Sql::new(format!(
                    "SELECT id FROM lib_queue.t WHERE id = {id}"
                )))
                .await
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    // The queued read would wait on its own lock if it ever ran.
    let other = lock(&dsn, "lib_queue.u").await;
    let queued_lib = lib.clone();
    let queued = tokio::spawn(async move {
        queued_lib
            .load_live(Sql::new("SELECT id FROM lib_queue.u WHERE id = 1"))
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    queued.abort();
    let _ = queued.await;
    held.batch_execute("ROLLBACK").await.expect("unlock");
    for read in occupied {
        read.await
            .expect("read task")
            .expect("a read Postgres answered");
    }
    // Eight fresh fallback reads need every turn: a cancelled read that ran would hold one, waiting on its lock.
    let fresh: Vec<_> = (0..8)
        .map(|id| {
            let lib = lib.clone();
            tokio::spawn(async move {
                lib.load_live(Sql::new(format!(
                    "SELECT id FROM lib_queue.v WHERE id = {id}"
                )))
                .await
            })
        })
        .collect();
    for read in fresh {
        let read = tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .expect("a fresh read finishes")
            .expect("read task");
        assert!(
            read.is_ok(),
            "a cancelled queued read took a turn: {read:?}"
        );
    }
    other.batch_execute("ROLLBACK").await.expect("unlock");
    lib.shutdown().await;
    clean(&dsn, "lib_queue").await;
}

/// Every I/O of Streamgres's runs on its own runtime, so waiting on it
/// from the only thread of a current-thread runtime cannot deadlock.
#[tokio::test(flavor = "current_thread")]
async fn blocking_operations_work_on_a_current_thread_runtime() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_block",
        "CREATE TABLE lib_block.t (id bigint PRIMARY KEY); INSERT INTO lib_block.t VALUES (1);",
    )
    .await;
    let lib = Streamgres::start(Config::new(&dsn).schemas(["lib_block"]))
        .wait()
        .unwrap();
    let block = Sql::new("SELECT id FROM lib_block.t");
    let (first, trace) = lib.load_live(block.clone()).with_trace().wait();
    assert_eq!(first.unwrap().len(), 1);
    assert_eq!(
        trace.served,
        Served::Memory,
        "the first read waits for its rows to load"
    );
    let rows = lib.load_live(block).wait().unwrap();
    assert_eq!(rows.len(), 1);
    lib.shutdown().wait();
    clean(&dsn, "lib_block").await;
}

/// Bind values too large for the cache's budget never decide whether a statement is supported: an unsupported one is still unsupported, a supported one is unavailable from memory.
#[tokio::test(flavor = "multi_thread")]
async fn oversized_binds_do_not_bypass_the_unsupported_policy() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_budget",
        "CREATE TABLE lib_budget.t (id bigint PRIMARY KEY, name text); INSERT INTO lib_budget.t VALUES (1, 'a');",
    )
    .await;
    let lib = start(&dsn, "lib_budget").await;
    until_memory(&lib, &Sql::new("SELECT id FROM lib_budget.t")).await;
    let large = "x".repeat(2 << 20);

    let before = lib.status();
    let unsupported =
        Sql::new("SELECT id FROM lib_budget.t WHERE name ILIKE $1").bind(large.as_str());
    let (read, trace) = lib.load_live(unsupported).with_trace().await;
    assert!(matches!(read, Err(Error::Unsupported(_))), "{read:?}");
    assert_eq!(trace.served, Served::Unsupported);
    let after = lib.status();
    assert_eq!(
        (after.fallbacks, after.fallback_errors),
        (before.fallbacks, before.fallback_errors),
        "the statement never reached Postgres"
    );

    // Supported SQL, but a bind whose type has no Postgres comparison with
    // its column: decided by the types alone, without reading the value.
    let before = lib.status();
    let mistyped = Sql::new("SELECT id FROM lib_budget.t WHERE id = $1").bind(large.as_str());
    let (read, trace) = lib.load_live(mistyped).with_trace().await;
    assert!(matches!(read, Err(Error::Unsupported(_))), "{read:?}");
    assert_eq!(trace.served, Served::Unsupported);
    let after = lib.status();
    assert_eq!(
        (after.fallbacks, after.fallback_errors),
        (before.fallbacks, before.fallback_errors)
    );

    let supported = Sql::new("SELECT id FROM lib_budget.t WHERE name = $1").bind(large.as_str());
    let (read, trace) = lib.load_live(supported).with_trace().await;
    assert!(
        matches!(read, Err(Error::Unavailable(_))),
        "over the budget, and Postgres is not allowed: {read:?}"
    );
    assert_eq!(trace.served, Served::Failed);

    lib.shutdown().await;
    clean(&dsn, "lib_budget").await;
}

/// A setup check that never completes does not hold `start()` past its start timeout; Streamgres starts with reads waiting for the engine.
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_setup_check_is_bounded_by_the_start_timeout() {
    let Some(dsn) = dsn() else { return };
    let _ = dsn;
    // TEST-NET-1: connections there hang until their own timeout.
    let unreachable = "postgresql://u:p@192.0.2.1:5432/db?connect_timeout=30";
    let started = tokio::time::timeout(
        Duration::from_millis(900),
        Streamgres::start(Config::new(unreachable).start_timeout(Duration::from_millis(500))),
    )
    .await
    .expect("start() returns within its timeout");
    let lib = started.expect("a start that does not wait for the engine");
    assert!(!lib.status().running);
    lib.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unavailable_admission_check_shares_the_reads_deadline() {
    let Some(dsn) = dsn() else { return };
    let _ = dsn;
    let unreachable = "postgresql://u:p@192.0.2.1:5432/db?connect_timeout=30";
    let lib = Streamgres::start(
        Config::new(unreachable)
            .start_timeout(Duration::ZERO)
            .read_wait(Duration::from_millis(300)),
    )
    .await
    .expect("a start whose origin is unavailable");
    let (read, trace) = lib
        .load_live(Sql::new("SELECT id FROM unavailable.t"))
        .with_trace()
        .await;
    assert!(matches!(read, Err(Error::NotReady(_))), "{read:?}");
    assert!(
        trace.took >= Duration::from_millis(300),
        "it waited: {trace}"
    );
    assert!(
        trace.took < Duration::from_secs(2),
        "one shared deadline: {trace}"
    );
    lib.shutdown().await;
}

/// A fallback read that outlasts its timeout is a structured timeout in the public error.
#[tokio::test(flavor = "multi_thread")]
async fn fallback_timeouts_are_structured_in_the_public_error() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_origin",
        "CREATE TABLE lib_origin.t (id bigint PRIMARY KEY, name text);",
    )
    .await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas(["lib_origin"])
            .fallback_to_postgres(true),
    )
    .await
    .expect("start");
    let held = lock(&dsn, "lib_origin.t").await;
    let read = lib
        .load_live(Sql::new("SELECT id FROM lib_origin.t WHERE name <> $1").bind(oversized()))
        .await;
    assert!(
        matches!(read, Err(Error::Origin(SessionError::Timeout(_)))),
        "{read:?}"
    );
    held.batch_execute("ROLLBACK").await.expect("unlock");
    lib.shutdown().await;
    clean(&dsn, "lib_origin").await;
}
