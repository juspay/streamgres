//! `on_change` against a live Postgres: the view once, then only what entered, changed or left, merged for a subscriber that fell behind.
//!
//! Set `STREAMGRES_PG_DSN`; without it every test here is skipped.

// A test reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::time::Duration;

use streamgres::{Change, Changes, Config, Error, Event, OwnedRow, Sql, Streamgres, Ttl};

fn dsn() -> Option<String> {
    support::pg_dsn("live watch scenario")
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

/// The next event, failing the test after ten seconds.
async fn next(changes: &mut Changes) -> Event {
    tokio::time::timeout(Duration::from_secs(10), changes.next())
        .await
        .expect("an event within ten seconds")
        .expect("the stream is open")
        .expect("no error")
}

/// What each change did to the row whose first column is `id`, as `id -> kind(old -> new)` in column 1.
fn summary(event: &Event) -> BTreeMap<i64, String> {
    event
        .changes()
        .iter()
        .map(|change| match change {
            Change::Entered { row, .. } => (int8(row, 0), format!("+{}", text(row, 1))),
            Change::Changed { old, new, .. } => {
                (int8(new, 0), format!("{}>{}", text(old, 1), text(new, 1)))
            }
            Change::Left { old, .. } => (int8(old, 0), format!("-{}", text(old, 1))),
        })
        .collect()
}

fn expect(pairs: &[(i64, &str)]) -> BTreeMap<i64, String> {
    pairs.iter().map(|(id, s)| (*id, (*s).to_owned())).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_sends_the_view_then_only_what_changed() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "watch_basic",
        "CREATE TABLE watch_basic.tickets (id int8 PRIMARY KEY, status text NOT NULL, desk int8 NOT NULL);
         INSERT INTO watch_basic.tickets VALUES (1, 'open', 1), (2, 'open', 1), (3, 'open', 2);",
    )
    .await;
    let lib = start(&dsn, "watch_basic").await;
    let sql = Sql::new(
        r#"SELECT "id", "status" FROM "watch_basic"."tickets" WHERE "desk" = $1 ORDER BY "id""#,
    )
    .bind(1i64);
    let mut changes = lib.on_change(sql.clone()).await.expect("watch");

    let snapshot = next(&mut changes).await;
    assert!(snapshot.is_snapshot());
    assert_eq!(snapshot.from(), snapshot.to());
    let ids: Vec<i64> = snapshot
        .changes()
        .iter()
        .map(|c| match c {
            Change::Entered { row, .. } => int8(row, 0),
            other => panic!("a snapshot only enters rows, not {other:?}"),
        })
        .collect();
    assert_eq!(ids, vec![1, 2], "the snapshot is in the query's order");

    let client = admin(&dsn).await;
    client
        .batch_execute("UPDATE watch_basic.tickets SET status = 'closed' WHERE id = 1")
        .await
        .expect("update");
    let event = next(&mut changes).await;
    assert!(!event.is_snapshot());
    assert_eq!(
        event.from(),
        snapshot.to(),
        "an event continues from the one before"
    );
    assert!(event.to() > event.from());
    assert_eq!(summary(&event), expect(&[(1, "open>closed")]));
    assert!(event.changes().iter().all(|c| c.at() == event.to()));

    client
        .batch_execute(
            "INSERT INTO watch_basic.tickets VALUES (4, 'open', 1);
             UPDATE watch_basic.tickets SET desk = 1 WHERE id = 3;
             UPDATE watch_basic.tickets SET desk = 2 WHERE id = 2;",
        )
        .await
        .expect("moves");
    let mut seen = BTreeMap::new();
    let mut last = event.to();
    while seen.len() < 3 {
        let event = next(&mut changes).await;
        assert_eq!(event.from(), last);
        last = event.to();
        seen.extend(summary(&event));
    }
    assert_eq!(seen, expect(&[(2, "-open"), (3, "+open"), (4, "+open")]));

    // A write the query does not read sends nothing.
    client
        .batch_execute("UPDATE watch_basic.tickets SET status = 'x' WHERE id = 2")
        .await
        .expect("unrelated");
    client
        .batch_execute("UPDATE watch_basic.tickets SET status = 'done' WHERE id = 4")
        .await
        .expect("related");
    let event = next(&mut changes).await;
    assert_eq!(summary(&event), expect(&[(4, "open>done")]));

    lib.shutdown().await;
    let ended = tokio::time::timeout(Duration::from_secs(10), changes.next())
        .await
        .expect("the stream ends");
    assert!(ended.is_none(), "a shutdown ends the stream cleanly");
    clean(&dsn, "watch_basic").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subscriber_that_falls_behind_gets_one_merged_event() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "watch_merge",
        "CREATE TABLE watch_merge.items (id int8 PRIMARY KEY, name text NOT NULL);
         INSERT INTO watch_merge.items VALUES (1, 'a'), (2, 'b');",
    )
    .await;
    let lib = start(&dsn, "watch_merge").await;
    let sql = Sql::new(r#"SELECT "id", "name" FROM "watch_merge"."items" ORDER BY "id""#);
    let mut slow = lib.on_change(sql.clone()).await.expect("slow");
    let mut fast = lib.on_change(sql.clone()).await.expect("fast");
    let snapshot = next(&mut slow).await;
    next(&mut fast).await;

    let client = admin(&dsn).await;
    for statement in [
        "UPDATE watch_merge.items SET name = 'a1' WHERE id = 1",
        "UPDATE watch_merge.items SET name = 'a2' WHERE id = 1",
        "INSERT INTO watch_merge.items VALUES (3, 'c')",
        "DELETE FROM watch_merge.items WHERE id = 3",
        "DELETE FROM watch_merge.items WHERE id = 2",
        "INSERT INTO watch_merge.items VALUES (2, 'b')",
        "INSERT INTO watch_merge.items VALUES (9, 'z')",
    ] {
        client.batch_execute(statement).await.expect(statement);
    }
    // The fast subscriber reads until the last commit lands.
    let mut seen = BTreeMap::new();
    while !seen.contains_key(&9) {
        let event = next(&mut fast).await;
        seen.extend(summary(&event));
    }
    let event = next(&mut slow).await;
    assert_eq!(event.from(), snapshot.to());
    assert!(event.txns() >= 1);
    assert_eq!(
        summary(&event),
        expect(&[(1, "a>a2"), (9, "+z")]),
        "only the net change: 3 came and went, 2 left and came back the same"
    );
    lib.shutdown().await;
    clean(&dsn, "watch_merge").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_a_window_and_a_count_are_watched() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "watch_shapes",
        "CREATE TABLE watch_shapes.desks (id int8 PRIMARY KEY, name text NOT NULL);
         CREATE TABLE watch_shapes.tickets (id int8 PRIMARY KEY, desk_id int8 NOT NULL, title text NOT NULL);
         INSERT INTO watch_shapes.desks VALUES (1, 'billing'), (2, 'support');
         INSERT INTO watch_shapes.tickets VALUES (10, 1, 't10'), (11, 2, 't11'), (12, 1, 't12');",
    )
    .await;
    let lib = start(&dsn, "watch_shapes").await;
    let client = admin(&dsn).await;

    let joined = Sql::new(
        r#"SELECT "tickets"."id", "desks"."name" FROM "watch_shapes"."tickets" INNER JOIN "watch_shapes"."desks" ON "desks"."id" = "tickets"."desk_id" ORDER BY "tickets"."id""#,
    );
    let mut join = lib.on_change(joined).await.expect("join");
    assert_eq!(next(&mut join).await.len(), 3);

    let window = Sql::new(
        r#"SELECT "id", "title" FROM "watch_shapes"."tickets" ORDER BY "id" DESC LIMIT 2"#,
    );
    let mut top = lib.on_change(window).await.expect("window");
    let snapshot = next(&mut top).await;
    let ids: Vec<i64> = snapshot
        .changes()
        .iter()
        .map(|c| match c {
            Change::Entered { row, .. } => int8(row, 0),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(ids, vec![12, 11]);

    let count = Sql::new(r#"SELECT COUNT(*) FROM "watch_shapes"."tickets""#);
    let mut counted = lib.on_change(count).await.expect("count");
    let snapshot = next(&mut counted).await;
    assert_eq!(snapshot.len(), 1);

    client
        .batch_execute("UPDATE watch_shapes.desks SET name = 'money' WHERE id = 1")
        .await
        .expect("rename desk");
    let mut seen = BTreeMap::new();
    while seen.len() < 2 {
        seen.extend(summary(&next(&mut join).await));
    }
    assert_eq!(
        seen,
        expect(&[(10, "billing>money"), (12, "billing>money")]),
        "a parent's change reaches each joined row by its own key"
    );

    client
        .batch_execute("INSERT INTO watch_shapes.tickets VALUES (13, 2, 't13')")
        .await
        .expect("insert");
    let mut seen = BTreeMap::new();
    while seen.len() < 2 {
        seen.extend(summary(&next(&mut top).await));
    }
    assert_eq!(
        seen,
        expect(&[(11, "-t11"), (13, "+t13")]),
        "the window slides"
    );

    let event = next(&mut counted).await;
    match event.changes() {
        [Change::Changed { old, new, key, .. }] => {
            assert_eq!((int8(old, 0), int8(new, 0)), (3, 4));
            assert_eq!(key.to_string(), "()");
        }
        other => panic!("a count changes its one row: {other:?}"),
    }
    lib.shutdown().await;
    clean(&dsn, "watch_shapes").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_stream_ends_its_watch_and_a_bad_statement_is_refused() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "watch_end",
        "CREATE TABLE watch_end.rows (id int8 PRIMARY KEY, v text NOT NULL);
         INSERT INTO watch_end.rows VALUES (1, 'a');",
    )
    .await;
    let lib = start(&dsn, "watch_end").await;
    let unsupported = lib
        .on_change(Sql::new(r#"SELECT "id" FROM "watch_end"."missing""#))
        .await;
    assert!(
        matches!(unsupported, Err(Error::Unsupported(_))),
        "{unsupported:?}"
    );

    let sql = Sql::new(r#"SELECT "id", "v" FROM "watch_end"."rows""#);
    let mut changes = lib.on_change(sql.clone()).await.expect("watch");
    next(&mut changes).await;
    drop(changes);
    // The query is still readable after its last subscriber left.
    let rows = lib
        .load_live(sql.clone())
        .ttl(Ttl::Forever)
        .await
        .expect("read");
    assert_eq!(rows.len(), 1);
    let mut again = lib.on_change(sql).await.expect("watch again");
    assert!(next(&mut again).await.is_snapshot());
    lib.shutdown().await;
    clean(&dsn, "watch_end").await;
}

/// A small seeded generator, so a failing run repeats.
struct Seeded(u64);

impl Seeded {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Applies `event` to `view`, failing on any change that does not follow from the view before it.
fn apply(view: &mut BTreeMap<Vec<u8>, (i64, String)>, event: &Event) {
    for change in event {
        let key = change.key().as_bytes().to_vec();
        match change {
            Change::Entered { row, .. } => {
                let before = view.insert(key, (int8(row, 0), text(row, 1)));
                assert!(before.is_none(), "{} entered twice", change.key());
            }
            Change::Changed { old, new, .. } => {
                let before = view.insert(key, (int8(new, 0), text(new, 1)));
                assert_eq!(
                    before,
                    Some((int8(old, 0), text(old, 1))),
                    "a change's old row is the row held"
                );
            }
            Change::Left { old, .. } => {
                let before = view.remove(&key);
                assert_eq!(
                    before,
                    Some((int8(old, 0), text(old, 1))),
                    "a leave's old row is the row held"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn applying_every_event_reproduces_the_query_under_random_writes() {
    let Some(dsn) = dsn() else { return };
    let seed = std::env::var("WATCH_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or(0x5eed_1234_u64);
    eprintln!("seed {seed:#x} (set WATCH_SEED to repeat)");
    prepare(
        &dsn,
        "watch_sim",
        "CREATE TABLE watch_sim.desks (id int8 PRIMARY KEY, name text NOT NULL, open bool NOT NULL);
         CREATE TABLE watch_sim.tickets (id int8 PRIMARY KEY, desk_id int8 NOT NULL, title text NOT NULL);
         INSERT INTO watch_sim.desks SELECT d, 'desk' || d, true FROM generate_series(1, 4) d;
         INSERT INTO watch_sim.tickets SELECT t, 1 + t % 4, 't' || t FROM generate_series(1, 20) t;",
    )
    .await;
    let lib = start(&dsn, "watch_sim").await;
    let queries = [
        r#"SELECT "id", "title" FROM "watch_sim"."tickets" WHERE "desk_id" IN (1, 2) ORDER BY "id""#,
        r#"SELECT "id", "title" FROM "watch_sim"."tickets" ORDER BY "desk_id" DESC, "id" LIMIT 5"#,
        r#"SELECT "tickets"."id", "desks"."name" FROM "watch_sim"."tickets" INNER JOIN "watch_sim"."desks" ON "desks"."id" = "tickets"."desk_id" WHERE "desks"."open" = true ORDER BY "tickets"."id""#,
    ];
    let mut watches = Vec::new();
    for sql in queries {
        let mut changes = lib.on_change(Sql::new(sql)).await.expect("watch");
        let mut view = BTreeMap::new();
        let snapshot = next(&mut changes).await;
        apply(&mut view, &snapshot);
        watches.push((sql, changes, view, snapshot.to()));
    }

    let client = admin(&dsn).await;
    let mut random = Seeded(seed | 1);
    let mut next_id = 100;
    for step in 0..300 {
        // Subscribers come and go mid-stream, and one schema change restarts the engine under them all.
        if step % 40 == 20 {
            let sql = queries[usize::try_from(random.below(3)).expect("small")];
            let mut changes = lib.on_change(Sql::new(sql)).await.expect("join");
            let mut view = BTreeMap::new();
            let snapshot = next(&mut changes).await;
            apply(&mut view, &snapshot);
            watches.push((sql, changes, view, snapshot.to()));
        }
        if step % 55 == 30 && watches.len() > queries.len() {
            watches.remove(
                queries.len()
                    + usize::try_from(random.below(2)).expect("small")
                        % (watches.len() - queries.len()),
            );
        }
        if step == 150 {
            client
                .batch_execute(
                    "ALTER TABLE watch_sim.desks ADD COLUMN floor int8 NOT NULL DEFAULT 0",
                )
                .await
                .expect("schema change");
        }
        let ticket = 1 + random.below(30);
        let desk = 1 + random.below(4);
        let statement = match random.below(6) {
            0 => {
                next_id += 1;
                format!(
                    "INSERT INTO watch_sim.tickets VALUES ({next_id}, {desk}, 't{}')",
                    random.below(1000)
                )
            }
            1 => format!("DELETE FROM watch_sim.tickets WHERE id = {ticket}"),
            2 => format!("UPDATE watch_sim.tickets SET desk_id = {desk} WHERE id = {ticket}"),
            3 => format!(
                "UPDATE watch_sim.tickets SET title = 't{}' WHERE id = {ticket}",
                random.below(1000)
            ),
            4 => format!("UPDATE watch_sim.desks SET open = NOT open WHERE id = {desk}"),
            _ => format!(
                "UPDATE watch_sim.desks SET name = 'desk{}' WHERE id = {desk}",
                random.below(100)
            ),
        };
        client.batch_execute(&statement).await.expect(&statement);
        // Take whatever has arrived, so subscribers see both single commits and merged ones.
        // The first subscriber of each query is slow: it takes events only every tenth step, so they merge.
        for (index, (sql, changes, view, last)) in watches.iter_mut().enumerate() {
            if index < queries.len() && step % 10 != 0 {
                continue;
            }
            while let Ok(Some(event)) =
                tokio::time::timeout(Duration::from_millis(random.below(3)), changes.next()).await
            {
                let event = event.unwrap_or_else(|error| {
                    panic!("step {step}, subscriber {index} of `{sql}`: {error}")
                });
                assert_eq!(event.from(), *last, "events continue from each other");
                *last = event.to();
                apply(view, &event);
            }
        }
    }

    for (sql, changes, view, last) in &mut watches {
        let expected = {
            let rows = client.query(*sql, &[]).await.expect("read Postgres");
            rows.iter()
                .map(|row| {
                    let id: i64 = row.get(0);
                    let value: String = row.get(1);
                    (id, value)
                })
                .collect::<BTreeMap<_, _>>()
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let applied: BTreeMap<i64, String> = view.values().cloned().collect();
            if applied == expected {
                break;
            }
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let event = tokio::time::timeout(left, changes.next())
                .await
                .unwrap_or_else(|_| {
                    panic!("`{sql}` never matched Postgres: {applied:?} against {expected:?}")
                })
                .expect("open")
                .expect("no error");
            assert_eq!(event.from(), *last);
            *last = event.to();
            apply(view, &event);
        }
    }
    lib.shutdown().await;
    clean(&dsn, "watch_sim").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn on_change_and_next_wait_on_a_thread_without_a_runtime() {
    let Some(dsn) = dsn() else { return };
    prepare(
        &dsn,
        "watch_wait",
        "CREATE TABLE watch_wait.t (id bigint PRIMARY KEY); INSERT INTO watch_wait.t VALUES (1);",
    )
    .await;
    let lib = start(&dsn, "watch_wait").await;
    let lib = std::thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        let mut changes = lib
            .on_change(Sql::new("SELECT id FROM watch_wait.t"))
            .wait()
            .expect("watch from a plain thread");
        let event = changes
            .next()
            .wait()
            .expect("the stream is open")
            .expect("no error");
        assert!(event.is_snapshot());
        let Change::Entered { row, .. } = &event.changes()[0] else {
            panic!("a snapshot enters its first row");
        };
        assert_eq!(int8(row, 0), 1);
        lib
    })
    .join()
    .expect("plain thread");
    lib.shutdown().await;
    clean(&dsn, "watch_wait").await;
}
