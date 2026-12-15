//! The database types the Diesel adapter names its binds by, against a live Postgres; skipped without `STREAMGRES_PG_DSN`.

use std::time::{Duration, Instant};

use crate::{Config, Rows, Served, Sql, Streamgres};

fn dsn() -> Option<String> {
    let dsn = std::env::var("STREAMGRES_PG_DSN").ok();
    if dsn.is_none() {
        eprintln!("STREAMGRES_PG_DSN not set: live type scenarios skipped");
    }
    dsn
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

/// A fresh schema with `tables`, added to the shared `streamgres` publication.
async fn prepare(dsn: &str, schema: &str, tables: &str) {
    let _setup = SETUP.lock().await;
    admin(dsn)
        .await
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE;
             CREATE SCHEMA {schema};
             {tables}
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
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

/// Reading the types again works from the only thread of a current-thread runtime.
#[tokio::test(flavor = "current_thread")]
async fn refreshing_types_works_on_a_current_thread_runtime() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_refresh",
        "CREATE TABLE lib_refresh.t (id bigint PRIMARY KEY);",
    )
    .await;
    let lib = Streamgres::start(Config::new(&dsn).schemas(["lib_refresh"]))
        .wait()
        .unwrap();
    lib.refresh_types().wait().unwrap();
    lib.shutdown().wait();
    clean(&dsn, "lib_refresh").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unqualified_type_metadata_follows_session_visibility() {
    let Some(dsn) = dsn() else { return };
    prepare(&dsn, "lib_typepath","CREATE TYPE lib_typepath.shadow_type AS ENUM ('a'); CREATE TYPE lib_typepath.hidden_type AS ENUM ('b'); CREATE SCHEMA lib_typehidden; CREATE TYPE lib_typehidden.shadow_type AS ENUM ('b'); CREATE TABLE lib_typepath.t (id bigint PRIMARY KEY);").await;
    // Streamgres's own connections take the search path from the DSN.
    let separator = if dsn.contains('?') { '&' } else { '?' };
    let with_path =
        format!("{dsn}{separator}options=-csearch_path%3Dlib_typehidden%2Clib_typepath%2Cpublic");
    let lib = start(&with_path, "lib_typepath").await;
    let expected: i64 = admin(&dsn)
        .await
        .query_one(
            "SELECT 'lib_typehidden.shadow_type'::regtype::oid::bigint",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        lib.type_oids("shadow_type", None).unwrap().0,
        u32::try_from(expected).unwrap()
    );
    assert_ne!(
        lib.type_oids("shadow_type", Some("lib_typepath"))
            .unwrap()
            .0,
        u32::try_from(expected).unwrap()
    );
    lib.shutdown().await;
    ddl(&dsn, "DROP SCHEMA lib_typehidden CASCADE").await;
    clean(&dsn, "lib_typepath").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_catalog_observation_refreshes_custom_types() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_firsttype",
        "CREATE TABLE lib_firsttype.t (id bigint PRIMARY KEY);",
    )
    .await;
    // Connected before start, so the type exists well before the watcher's first look and skips the setup lock.
    let client = admin(&dsn).await;
    let lib = start(&dsn, "lib_firsttype").await;
    // No explicit refresh or Diesel lookup retry: background discovery must
    // include a type created before its first catalog observation.
    client
        .batch_execute("CREATE TYPE lib_firsttype.first_type AS ENUM ('a')")
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while lib.type_oids("first_type", Some("lib_firsttype")).is_none() {
        assert!(
            Instant::now() < deadline,
            "the first catalog observation skipped metadata"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    lib.shutdown().await;
    clean(&dsn, "lib_firsttype").await;
}

/// A custom type's bind keeps its own OID on Streamgres's pool: an
/// optional filter (`$1 IS NULL OR …`), which Postgres can type only from
/// the bind, reads on the fallback as it does for the application.
#[tokio::test(flavor = "multi_thread")]
async fn custom_type_binds_keep_their_oid_on_the_default_pool() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "lib_oid",
        "CREATE TYPE lib_oid.state AS ENUM ('open', 'closed');
         CREATE TABLE lib_oid.t (id bigint PRIMARY KEY, state lib_oid.state NOT NULL, note text NOT NULL);
         INSERT INTO lib_oid.t VALUES (1, 'open', 'a'), (2, 'closed', 'b');",
    )
    .await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas(["lib_oid"])
            .fallback_to_postgres(true),
    )
    .await
    .expect("start");
    let (state, _) = lib
        .type_oids("state", Some("lib_oid"))
        .expect("the enum's OIDs");
    // A bind over the evaluation budget sends the read to the fallback.
    let sql = Sql::new("SELECT id FROM lib_oid.t WHERE state = $1 AND note <> $2")
        .bind_raw(state, Some(b"open".to_vec()))
        .bind("x".repeat(2 << 20));

    let (read, trace) = lib.load_live(sql).with_trace().await;
    assert_eq!(trace.served, Served::Postgres, "{trace}");
    let rows = read.expect("the fallback types the bind by its OID");
    assert_eq!((rows.len(), int8(&rows, 0, 0)), (1, Some(1)));

    lib.shutdown().await;
    clean(&dsn, "lib_oid").await;
}
