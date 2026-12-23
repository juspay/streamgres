//! `on_change` listeners and lifecycles against a live Postgres: handlers run in order and stop as asked, errors and panics are counted, shutdown stops them, and a Watch survives an engine restart.
//!
//! Set `STREAMGRES_PG_DSN`; without it every test here is skipped.

// A test reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use streamgres::{
    Cause, Change, Changes, Config, Error, Event, Flow, OwnedRow, Sql, Streamgres,
    SubscriptionKind, SubscriptionState,
};
use tokio::sync::mpsc;

fn dsn() -> Option<String> {
    support::pg_dsn("live listener scenario")
}

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

static SETUP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const PUBLICATION: &str = "DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;";

async fn prepare(dsn: &str, schema: &str, tables: &str) {
    let _setup = SETUP.lock().await;
    admin(dsn)
        .await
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

async fn start(dsn: &str, schema: &str) -> Streamgres {
    Streamgres::start(Config::new(dsn).schemas([schema]))
        .await
        .expect("start")
}

fn int8(row: &OwnedRow, column: usize) -> i64 {
    i64::from_be_bytes(
        row.bytes(column)
            .expect("not null")
            .try_into()
            .expect("int8"),
    )
}

fn text(row: &OwnedRow, column: usize) -> String {
    String::from_utf8(row.bytes(column).expect("not null").to_vec()).expect("utf-8")
}

/// Waits up to ten seconds for `done`.
async fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn next(changes: &mut Changes) -> Event {
    tokio::time::timeout(Duration::from_secs(15), changes.next())
        .await
        .expect("an event within fifteen seconds")
        .expect("the stream is open")
        .expect("no error")
}

/// The `(id, column 1)` of each change, sorted, with a sign for its kind.
fn summary(event: &Event) -> Vec<String> {
    let mut lines: Vec<String> = event
        .changes()
        .iter()
        .map(|change| match change {
            Change::Entered { row, .. } => format!("+{} {}", int8(row, 0), text(row, 1)),
            Change::Changed { old, new, .. } => {
                format!("{} {}>{}", int8(new, 0), text(old, 1), text(new, 1))
            }
            Change::Left { old, .. } => format!("-{} {}", int8(old, 0), text(old, 1)),
        })
        .collect();
    lines.sort();
    lines
}

const TABLE: &str = "CREATE TABLE {s}.items (id int8 PRIMARY KEY, name text NOT NULL);
     INSERT INTO {s}.items VALUES (1, 'a'), (2, 'b');";

fn items(schema: &str) -> Sql {
    Sql::new(format!(
        r#"SELECT "id", "name" FROM "{schema}"."items" ORDER BY "id""#
    ))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_listener_runs_each_event_in_order_and_stops_when_its_handler_asks() {
    let Some(dsn) = dsn() else { return };
    let schema = "listen_flow";
    prepare(&dsn, schema, &TABLE.replace("{s}", schema)).await;
    let lib = start(&dsn, schema).await;
    let (sent, mut seen) = mpsc::unbounded_channel();
    let listener = lib
        .on_change(items(schema))
        .name("items listener")
        .spawn(move |event: Event| {
            let sent = sent.clone();
            async move {
                let stop = event.changes().iter().any(
                    |change| matches!(change, Change::Entered { row, .. } if int8(row, 0) == 99),
                );
                sent.send((event.is_snapshot(), summary(&event)))
                    .expect("the test listens");
                Ok::<_, String>(if stop { Flow::Stop } else { Flow::Continue })
            }
        })
        .await
        .expect("spawn");
    assert_eq!(listener.name(), "items listener");
    let (snapshot, rows) = seen.recv().await.expect("snapshot");
    assert!(snapshot);
    assert_eq!(rows, vec!["+1 a", "+2 b"]);

    let status = lib.status();
    assert_eq!(status.watches.len(), 1);
    let watch = &status.watches[0];
    assert_eq!(watch.rows, 2);
    assert!(watch.memory_bytes > 0);
    assert!(
        status.memory_bytes >= watch.memory_bytes,
        "a view counts within the memory budget"
    );
    assert_eq!(watch.subscriptions.len(), 1);
    assert_eq!(watch.subscriptions[0].name, "items listener");
    assert_eq!(watch.subscriptions[0].kind, SubscriptionKind::Listener);

    let client = admin(&dsn).await;
    for statement in [
        "UPDATE {s}.items SET name = 'a1' WHERE id = 1",
        "INSERT INTO {s}.items VALUES (3, 'c')",
        "DELETE FROM {s}.items WHERE id = 2",
    ] {
        client
            .batch_execute(&statement.replace("{s}", schema))
            .await
            .expect(statement);
    }
    let mut changes = Vec::new();
    while changes.len() < 3 {
        let (snapshot, rows) = seen.recv().await.expect("an event");
        assert!(!snapshot, "a snapshot is only ever first");
        changes.extend(rows);
    }
    changes.sort();
    assert_eq!(changes, vec!["+3 c", "-2 b", "1 a>a1"]);

    client
        .batch_execute(&format!("INSERT INTO {schema}.items VALUES (99, 'stop')"))
        .await
        .expect("stop row");
    tokio::time::timeout(Duration::from_secs(10), listener.stopped())
        .await
        .expect("the listener stops")
        .expect("cleanly");
    assert!(listener.is_stopped());
    let status = lib.status();
    let ended = status.stopped_listeners.last().expect("remembered");
    assert_eq!(ended.name, "items listener");
    assert_eq!(ended.state, SubscriptionState::Stopped);
    until("the Watch goes once its listener stopped", || {
        lib.status()
            .watches
            .iter()
            .all(|watch| watch.subscriptions.is_empty())
    })
    .await;
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_listener_keeps_running_until_stopped_and_errors_do_not_stop_it() {
    let Some(dsn) = dsn() else { return };
    let schema = "listen_stop";
    prepare(&dsn, schema, &TABLE.replace("{s}", schema)).await;
    let lib = start(&dsn, schema).await;
    let events = Arc::new(AtomicUsize::new(0));
    let counted = events.clone();
    let listener = lib
        .on_change(items(schema))
        .spawn(move |event: Event| {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                // Every event after the snapshot fails; the listener must go on regardless.
                if event.is_snapshot() {
                    Ok(Flow::Continue)
                } else {
                    Err("the handler failed")
                }
            }
        })
        .await
        .expect("spawn");
    let name = listener.name().to_owned();
    assert!(
        name.contains("library_listener.rs"),
        "the call site names it: {name}"
    );
    let handle = listener.clone();
    drop(listener);
    until("the snapshot", || events.load(Ordering::SeqCst) == 1).await;

    let client = admin(&dsn).await;
    for value in ["x", "y"] {
        // Counted before the write, whose event may arrive before the write returns.
        let want = events.load(Ordering::SeqCst) + 1;
        client
            .batch_execute(&format!(
                "UPDATE {schema}.items SET name = '{value}' WHERE id = 1"
            ))
            .await
            .expect("update");
        until("a dropped listener still runs", || {
            events.load(Ordering::SeqCst) >= want
        })
        .await;
    }
    // An error is counted just after its handler returns.
    until("both errors are counted", || {
        lib.status().watches[0].subscriptions[0].errors >= 2
    })
    .await;
    let status = lib.status();
    let subscription = &status.watches[0].subscriptions[0];
    assert_eq!(subscription.state, SubscriptionState::Running);

    handle.stop();
    tokio::time::timeout(Duration::from_secs(10), handle.stopped())
        .await
        .expect("stops")
        .expect("cleanly");
    let after = events.load(Ordering::SeqCst);
    client
        .batch_execute(&format!(
            "UPDATE {schema}.items SET name = 'z' WHERE id = 1"
        ))
        .await
        .expect("update");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        events.load(Ordering::SeqCst),
        after,
        "a stopped listener takes nothing more"
    );
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_handler_fails_its_listener_and_shutdown_aborts_a_stuck_one() {
    let Some(dsn) = dsn() else { return };
    let schema = "listen_panic";
    prepare(&dsn, schema, &TABLE.replace("{s}", schema)).await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas([schema])
            .shutdown_wait(Duration::from_millis(300)),
    )
    .await
    .expect("start");
    let panics = lib
        .on_change(items(schema))
        .name("panics")
        .spawn(|event: Event| async move {
            assert!(event.is_snapshot(), "the handler's own bug");
            Ok::<_, String>(Flow::Continue)
        })
        .await
        .expect("spawn");
    let idle = lib
        .on_change(items(schema))
        .name("idle")
        .spawn(|_: Event| async { Ok::<_, String>(Flow::Continue) })
        .await
        .expect("spawn");
    let (entered, mut stuck_started) = mpsc::unbounded_channel();
    let stuck = lib
        .on_change(items(schema))
        .name("stuck")
        .spawn(move |event: Event| {
            let entered = entered.clone();
            async move {
                if !event.is_snapshot() {
                    let _ = entered.send(());
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                }
                Ok::<_, String>(Flow::Continue)
            }
        })
        .await
        .expect("spawn");

    admin(&dsn)
        .await
        .batch_execute(&format!(
            "UPDATE {schema}.items SET name = 'boom' WHERE id = 1"
        ))
        .await
        .expect("update");
    let failed = tokio::time::timeout(Duration::from_secs(10), panics.stopped())
        .await
        .expect("the panic ends it");
    match failed {
        Err(Error::Panicked(message)) => assert!(message.contains("the handler's own bug")),
        other => panic!("a panic fails the listener: {other:?}"),
    }
    let status = lib.status();
    let ended = status
        .stopped_listeners
        .iter()
        .find(|s| s.name == "panics")
        .expect("listed");
    assert!(matches!(&ended.state, SubscriptionState::Failed(m) if m.contains("panicked")));

    stuck_started
        .recv()
        .await
        .expect("the stuck handler is on its event");
    let started = Instant::now();
    lib.shutdown().await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the shutdown wait bounds a stuck handler"
    );
    assert!(
        matches!(stuck.stopped().await, Err(Error::Stopped(_))),
        "a stuck handler is aborted"
    );
    assert!(
        idle.stopped().await.is_ok(),
        "an idle listener stops cleanly at shutdown"
    );
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_resyncs_across_an_engine_restart_and_ends_when_the_schema_breaks_it() {
    let Some(dsn) = dsn() else { return };
    let schema = "listen_restart";
    prepare(
        &dsn,
        schema,
        &"CREATE TABLE {s}.items (id int8 PRIMARY KEY, name text NOT NULL, note text NOT NULL DEFAULT '');
          INSERT INTO {s}.items VALUES (1, 'a'), (2, 'b');"
            .replace("{s}", schema),
    )
    .await;
    let lib = start(&dsn, schema).await;
    let mut names = lib.on_change(items(schema)).await.expect("names");
    let notes_sql = Sql::new(format!(
        r#"SELECT "id", "note" FROM "{schema}"."items" ORDER BY "id""#
    ));
    let mut notes = lib.on_change(notes_sql).await.expect("notes");
    let snapshot = next(&mut names).await;
    next(&mut notes).await;
    let restarts = lib.status().restarts;

    ddl(
        &dsn,
        &"ALTER TABLE {s}.items ADD COLUMN tags text NOT NULL DEFAULT '';
          INSERT INTO {s}.items (id, name) VALUES (3, 'c');"
            .replace("{s}", schema),
    )
    .await;
    let resync = next(&mut names).await;
    assert!(
        lib.status().restarts > restarts,
        "the schema change restarted the engine"
    );
    assert_eq!(resync.cause(), Cause::Resync);
    assert_eq!(
        resync.from(),
        snapshot.to(),
        "a re-sync continues from the last event"
    );
    assert_eq!(
        summary(&resync),
        vec!["+3 c"],
        "the rows that entered during the restart arrive"
    );

    admin(&dsn)
        .await
        .batch_execute(&format!(
            "UPDATE {schema}.items SET name = 'b1' WHERE id = 2"
        ))
        .await
        .expect("update");
    let after = next(&mut names).await;
    assert_eq!(after.cause(), Cause::Commit);
    assert_eq!(summary(&after), vec!["2 b>b1"]);

    ddl(
        &dsn,
        &"ALTER TABLE {s}.items DROP COLUMN note;
          UPDATE {s}.items SET name = 'c1' WHERE id = 3;"
            .replace("{s}", schema),
    )
    .await;
    let ended = loop {
        match tokio::time::timeout(Duration::from_secs(15), notes.next())
            .await
            .expect("ends")
        {
            Some(Ok(event)) => assert_ne!(event.cause(), Cause::Commit, "{event:?}"),
            other => break other,
        }
    };
    assert!(
        matches!(ended, Some(Err(Error::SchemaChanged(_)))),
        "{ended:?}"
    );
    assert!(notes.next().await.is_none(), "an error ends the stream");
    let still = next(&mut names).await;
    assert!(
        summary(&still).contains(&"3 c>c1".to_owned()),
        "a watch the change did not break goes on"
    );
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn truncate_keyless_tables_shared_watches_and_a_stopped_streamgres() {
    let Some(dsn) = dsn() else { return };
    let schema = "listen_edges";
    prepare(
        &dsn,
        schema,
        &"CREATE TABLE {s}.items (id int8 PRIMARY KEY, name text NOT NULL);
          CREATE TABLE {s}.loose (name text NOT NULL);
          INSERT INTO {s}.items VALUES (1, 'a'), (2, 'b');
          INSERT INTO {s}.loose VALUES ('x');"
            .replace("{s}", schema),
    )
    .await;
    let lib = start(&dsn, schema).await;
    let loose = Sql::new(format!(r#"SELECT "name" FROM "{schema}"."loose""#));
    // The catalog leaves out a table with no primary key, so neither call knows it.
    let refused = lib.on_change(loose.clone()).await;
    assert!(
        matches!(&refused, Err(Error::Unsupported(_))),
        "{refused:?}"
    );
    assert!(matches!(
        lib.load_live(loose).await,
        Err(Error::Unsupported(_))
    ));

    let mut first = lib.on_change(items(schema)).await.expect("first");
    let mut second = lib.on_change(items(schema)).await.expect("second");
    next(&mut first).await;
    next(&mut second).await;
    let status = lib.status();
    assert_eq!(status.watches.len(), 1, "one Watch per statement");
    assert_eq!(status.watches[0].subscriptions.len(), 2);

    admin(&dsn)
        .await
        .batch_execute(&format!("TRUNCATE {schema}.items"))
        .await
        .expect("truncate");
    let event = next(&mut first).await;
    assert_eq!(event.txns(), 1, "a truncate is one commit");
    assert_eq!(
        summary(&event),
        vec!["-1 a", "-2 b"],
        "every row leaves at once"
    );
    // The second subscriber has not taken its event: it is pending.
    let status = lib.status();
    let pending = status.watches[0]
        .subscriptions
        .iter()
        .map(|s| s.pending_changes)
        .max();
    assert_eq!(pending, Some(2));
    assert_eq!(summary(&next(&mut second).await), vec!["-1 a", "-2 b"]);

    lib.shutdown().await;
    assert!(
        first.next().await.is_none(),
        "shutdown ends a stream cleanly"
    );
    let late = lib.on_change(items(schema)).await;
    assert!(late.is_err(), "no subscription after shutdown: {late:?}");
    clean(&dsn, schema).await;
}
