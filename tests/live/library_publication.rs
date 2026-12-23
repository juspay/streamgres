//! Which tables the publication can keep current, against a live Postgres.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::time::{Duration, Instant};
use streamgres::{Config, Error, Served, Sql, Streamgres};

// These tests change the shared publication's options, so they run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const PUBLICATION: &str = "DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;";

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

// A fresh schema holding `tables`; `publish` adds them to the publication its own way.
async fn prepare(dsn: &str, schema: &str, tables: &str, publish: &str) {
    admin(dsn)
        .await
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}; {tables} {PUBLICATION} {publish}"
        ))
        .await
        .expect("prepare");
}

async fn start(dsn: &str, schema: &str) -> Result<Streamgres, Error> {
    Streamgres::start(
        Config::new(dsn)
            .schemas([schema])
            .start_timeout(Duration::from_secs(10)),
    )
    .await
}

async fn clean(dsn: &str, schema: &str) {
    let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE;");
    admin(dsn)
        .await
        .batch_execute(&sql)
        .await
        .expect("clean up");
}

// Reads until memory answers with `count` rows, for at most ten seconds.
async fn until_memory_count(lib: &Streamgres, sql: &Sql, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (rows, trace) = lib.load_live(sql.clone()).with_trace().await;
        let rows = rows.expect("read");
        if trace.served == Served::Memory && rows.len() == count {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "memory never held {count} rows: {trace}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn setup_error(started: Result<Streamgres, Error>) -> String {
    match started {
        Err(Error::Setup(reason)) => reason,
        Ok(_) => panic!("start accepted a publication that cannot keep the tables current"),
        Err(other) => panic!("expected a setup error, got {other:?}"),
    }
}

const PARTITIONED: &str = "CREATE TABLE pub_part.orders (id int8, region text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
     CREATE TABLE pub_part.orders_in PARTITION OF pub_part.orders FOR VALUES IN ('in');
     CREATE TABLE pub_part.orders_us PARTITION OF pub_part.orders FOR VALUES IN ('us');
     INSERT INTO pub_part.orders VALUES (1, 'in'), (2, 'us');";

// Without it, changes arrive under the partitions' names and the root's result would never change.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_table_needs_publish_via_partition_root() {
    let Some(dsn) = support::pg_dsn("publication scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let publish = "ALTER PUBLICATION streamgres SET (publish_via_partition_root = false);
                   ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA pub_part;";
    prepare(&dsn, "pub_part", PARTITIONED, publish).await;
    let started = start(&dsn, "pub_part").await;
    clean(&dsn, "pub_part").await;
    let reason = setup_error(started);
    assert!(reason.contains("publish_via_partition_root"), "{reason}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_table_follows_writes_through_its_root() {
    let Some(dsn) = support::pg_dsn("publication scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let publish = "ALTER PUBLICATION streamgres SET (publish_via_partition_root = true);
                   ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA pub_part;";
    prepare(&dsn, "pub_part", PARTITIONED, publish).await;
    let lib = start(&dsn, "pub_part").await.expect("start");
    let sql = Sql::new("SELECT id FROM pub_part.orders ORDER BY id");
    until_memory_count(&lib, &sql, 2).await;
    let write = "INSERT INTO pub_part.orders VALUES (3, 'in');";
    admin(&dsn).await.batch_execute(write).await.expect("write");
    until_memory_count(&lib, &sql, 3).await;
    lib.shutdown().await;
    clean(&dsn, "pub_part").await;
}

// Postgres never publishes an unlogged table, and sends some deletes without the primary key, so those tables are left out rather than blocking the start.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_the_feed_cannot_follow_is_left_out_and_the_rest_is_served() {
    let Some(dsn) = support::pg_dsn("publication scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let tables = "SET search_path = pub_left_out;
        CREATE TABLE kept (id int8 PRIMARY KEY);
        CREATE TABLE kept_full (id int8 PRIMARY KEY DEFERRABLE);
        ALTER TABLE kept_full REPLICA IDENTITY FULL;
        CREATE TABLE kept_index (id int8 PRIMARY KEY, n int8 NOT NULL);
        CREATE UNIQUE INDEX covers ON kept_index (n, id);
        ALTER TABLE kept_index REPLICA IDENTITY USING INDEX covers;
        CREATE TABLE dropped_index (id int8 PRIMARY KEY);
        CREATE UNIQUE INDEX dropped ON dropped_index (id);
        ALTER TABLE dropped_index REPLICA IDENTITY USING INDEX dropped;
        DROP INDEX dropped;
        CREATE TABLE parted (id int8 PRIMARY KEY, n int8 NOT NULL) PARTITION BY RANGE (id);
        CREATE TABLE part PARTITION OF parted FOR VALUES FROM (0) TO (9);
        CREATE UNIQUE INDEX part_lacks ON part (n);
        ALTER TABLE part REPLICA IDENTITY USING INDEX part_lacks;
        CREATE UNLOGGED TABLE scratch (id int8 PRIMARY KEY);
        CREATE TABLE deferred_key (id int8 PRIMARY KEY DEFERRABLE);
        CREATE TABLE lacking (id int8 PRIMARY KEY, n int8 NOT NULL);
        CREATE UNIQUE INDEX lacks ON lacking (n);
        ALTER TABLE lacking REPLICA IDENTITY USING INDEX lacks;
        CREATE TABLE including (id int8 PRIMARY KEY, n int8 NOT NULL);
        CREATE UNIQUE INDEX includes ON including (n) INCLUDE (id);
        ALTER TABLE including REPLICA IDENTITY USING INDEX includes;";
    let publish = "ALTER PUBLICATION streamgres SET (publish_via_partition_root = true);
                   ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA pub_left_out;";
    prepare(&dsn, "pub_left_out", tables, publish).await;
    let lib = start(&dsn, "pub_left_out").await.expect("start");
    let read = |table: &str| Sql::new(format!("SELECT id FROM pub_left_out.{table}"));
    for table in ["kept", "kept_full", "kept_index"] {
        until_memory_count(&lib, &read(table), 0).await;
    }
    // Like a table without a primary key, a left-out table is not one Streamgres knows.
    for table in [
        "scratch",
        "deferred_key",
        "lacking",
        "including",
        "dropped_index",
        "parted",
    ] {
        let left_out = lib.load_live(read(table)).await;
        assert!(
            matches!(&left_out, Err(Error::Unsupported(reason)) if reason.contains(table)),
            "{table}: {left_out:?}"
        );
    }
    lib.shutdown().await;
    clean(&dsn, "pub_left_out").await;
}

// A publication missing any kind of write would let memory go stale without an error.
#[tokio::test(flavor = "multi_thread")]
async fn every_kind_of_write_must_be_published() {
    let Some(dsn) = support::pg_dsn("publication scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let tables = "CREATE TABLE pub_writes.kept (id int8 PRIMARY KEY);";
    let publish = "ALTER PUBLICATION streamgres SET (publish = 'insert, update');
                   ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA pub_writes;";
    prepare(&dsn, "pub_writes", tables, publish).await;
    let started = start(&dsn, "pub_writes").await;
    let fix = "ALTER PUBLICATION streamgres SET (publish = 'insert, update, delete, truncate')";
    admin(&dsn).await.batch_execute(fix).await.expect("restore");
    clean(&dsn, "pub_writes").await;
    let reason = setup_error(started);
    assert!(reason.contains(fix), "{reason}");
}

// A row filter streams only some rows, so memory would hold a table that is not whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_filter_is_a_setup_error() {
    let Some(dsn) = support::pg_dsn("publication scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let tables = "CREATE TABLE pub_filter.orders (id int8 PRIMARY KEY, status text);";
    let publish =
        "ALTER PUBLICATION streamgres ADD TABLE pub_filter.orders WHERE (status <> 'draft');";
    prepare(&dsn, "pub_filter", tables, publish).await;
    let started = start(&dsn, "pub_filter").await;
    clean(&dsn, "pub_filter").await;
    let reason = setup_error(started);
    assert!(reason.contains("pub_filter.orders"), "{reason}");
}

// A column list streams only some columns, so the rest would never change in memory.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_list_is_a_setup_error() {
    let Some(dsn) = support::pg_dsn("publication scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let tables = "CREATE TABLE pub_columns.orders (id int8 PRIMARY KEY, status text, note text);";
    // Postgres allows column lists only in a publication that names its tables one by one.
    let publish = "DROP PUBLICATION streamgres;
                   CREATE PUBLICATION streamgres FOR TABLE pub_columns.orders (id, status);";
    prepare(&dsn, "pub_columns", tables, publish).await;
    let started = start(&dsn, "pub_columns").await;
    clean(&dsn, "pub_columns").await;
    // The other tests add whole schemas, which Postgres refuses beside a column list.
    admin(&dsn)
        .await
        .batch_execute("DROP PUBLICATION streamgres;")
        .await
        .expect("drop");
    let reason = setup_error(started);
    assert!(reason.contains("pub_columns.orders"), "{reason}");
}
