//! Startup policy with Streamgres's own connections.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::time::Duration;
use streamgres::{Config, Error, Streamgres};

/// A database that never answers: connections to a reserved address
/// (TEST-NET-1) hang until their own timeout.
const UNREACHABLE: &str = "postgresql://u:p@192.0.2.1:5432/db?connect_timeout=30";

#[tokio::test]
async fn a_start_stops_waiting_at_its_deadline() {
    // `start()` is a `Future` itself, so it can be spawned as well as awaited.
    let starting = tokio::spawn(Streamgres::start(
        Config::new(UNREACHABLE).start_timeout(Duration::from_millis(20)),
    ));
    let started = tokio::time::timeout(Duration::from_secs(2), starting).await;
    let lib = started
        .expect("startup returns within its timeout")
        .expect("the start task")
        .expect("an unready engine does not fail the start");
    assert!(!lib.status().running);
    lib.shutdown().await;
}

/// With no `streamgres` publication the start fails with the SQL that creates it; this test binary is the only one that drops it.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_publication_is_a_setup_error() {
    let Some(dsn) = support::pg_dsn("setup scenario") else {
        return;
    };
    let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
        .batch_execute("DROP PUBLICATION IF EXISTS streamgres;")
        .await
        .expect("drop the publication");
    let started = Streamgres::start(
        Config::new(&dsn)
            .schemas(["review_missing"])
            .start_timeout(Duration::from_secs(3)),
    )
    .await;
    if let Ok(lib) = &started {
        lib.shutdown().await;
    }
    assert!(
        matches!(&started, Err(Error::Setup(reason)) if reason.contains("CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA review_missing")),
        "{:?}",
        started.err()
    );
}
