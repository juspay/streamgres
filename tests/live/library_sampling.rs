//! Freshness sampling against a live Postgres, in a test binary of its
//! own: other tests' schema changes would force reader checks that need
//! the very pool this test holds.
//!
//! Set `STREAMGRES_PG_DSN` (a database with `wal_level = logical`);
//! without it the test is skipped.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::time::{Duration, Instant};

use streamgres::{Config, Served, Sql, Streamgres};

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

/// A pool held by a slow fallback read does not starve the freshness
/// samples: a query already in memory keeps answering from memory for
/// longer than `max_lag`.
#[tokio::test(flavor = "multi_thread")]
async fn a_saturated_pool_leaves_warm_queries_in_memory() {
    let Some(dsn) = support::pg_dsn("sampling scenario") else {
        return;
    };
    let client = admin(&dsn).await;
    client
        .batch_execute(
            "DROP SCHEMA IF EXISTS lib_sample CASCADE;
             CREATE SCHEMA lib_sample;
             CREATE TABLE lib_sample.t (id bigint PRIMARY KEY);
             INSERT INTO lib_sample.t VALUES (1);
             CREATE TABLE lib_sample.slow (id bigint PRIMARY KEY);
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA lib_sample;",
        )
        .await
        .expect("prepare");
    let lib = Streamgres::start(Config::new(&dsn).schemas(["lib_sample"]).max_connections(1))
        .await
        .unwrap();

    let warm = Sql::new("SELECT id FROM lib_sample.t");
    let deadline = Instant::now() + Duration::from_secs(10);
    while lib.load_live(warm.clone()).with_trace().await.1.served != Served::Memory {
        assert!(Instant::now() < deadline, "never answered from memory");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A first read of a locked table holds the pool's only connection for four seconds, longer than the lag bound.
    let held = admin(&dsn).await;
    held.batch_execute("BEGIN; LOCK TABLE lib_sample.slow IN ACCESS EXCLUSIVE MODE;")
        .await
        .expect("lock");
    let holder = {
        let lib = lib.clone();
        tokio::spawn(async move {
            lib.load_live(Sql::new("SELECT id FROM lib_sample.slow"))
                .await
        })
    };
    let unlock = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(4)).await;
        held.batch_execute("ROLLBACK").await.expect("unlock");
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let until = Instant::now() + Duration::from_secs(3);
    while Instant::now() < until {
        let (read, trace) = lib.load_live(warm.clone()).with_trace().await;
        assert_eq!(trace.served, Served::Memory, "{trace}");
        assert_eq!(read.unwrap().len(), 1);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    unlock.await.unwrap();
    holder.await.unwrap().expect("the slow read finishes");

    lib.shutdown().await;
    client
        .batch_execute("DROP SCHEMA lib_sample CASCADE;")
        .await
        .expect("clean up");
}
