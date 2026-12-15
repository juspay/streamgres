//! End-to-end bench of `on_change` against a live Postgres, through the public API only: commit-to-event latency and throughput as the view, the number of Watches, the subscribers and a join's fan-out grow.
//!
//! ```bash
//! STREAMGRES_PG_DSN=postgresql://postgres:postgres@127.0.0.1:54329/streamgres_bench cargo run --release --bin watch_bench
//! ```
//!
//! The database's name must contain `bench`: the bench drops and recreates the `wbench` schema there. `WATCH_BENCH_ONLY` picks scenarios (`size,watches,subscribers,join`).

use std::time::{Duration, Instant};

use streamgres::{Change, Changes, Config, Event, Sql, Streamgres};

/// Sequential writes per measured point, each waited for before the next.
const SEQUENTIAL: usize = 200;
/// Writes sent without waiting, to measure throughput and merging.
const BURST: usize = 2_000;
/// The longest a single event may take before the bench gives up.
const EVENT_WAIT: Duration = Duration::from_secs(30);

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let Ok(dsn) = std::env::var("STREAMGRES_PG_DSN") else {
        return println!(
            "set STREAMGRES_PG_DSN to a database with wal_level = logical and `bench` in its name"
        );
    };
    let name = dsn
        .rsplit('/')
        .next()
        .unwrap_or("")
        .split('?')
        .next()
        .unwrap_or("");
    if !name.contains("bench") {
        return println!(
            "{dsn} does not name a database with `bench` in its name; the bench drops the `wbench` schema there"
        );
    }
    println!(
        "watch bench: commit {}, {} logical CPUs",
        option_env!("GIT_COMMIT").unwrap_or("unknown"),
        std::thread::available_parallelism().map_or(0, usize::from)
    );
    let client = admin(&dsn).await;
    if wanted("size") {
        view_size(&dsn, &client).await;
    }
    if wanted("watches") {
        watch_count(&dsn, &client).await;
    }
    if wanted("subscribers") {
        subscriber_count(&dsn, &client).await;
    }
    if wanted("join") {
        join_fan_out(&dsn, &client).await;
    }
    client
        .batch_execute("DROP SCHEMA IF EXISTS wbench CASCADE")
        .await
        .expect("clean up");
}

fn wanted(scenario: &str) -> bool {
    std::env::var("WATCH_BENCH_ONLY")
        .map_or(true, |only| only.split(',').any(|s| s.trim() == scenario))
}

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

/// A fresh `wbench` schema holding `tables`, published, and Streamgres started on it.
async fn fresh(dsn: &str, client: &tokio_postgres::Client, tables: &str) -> Streamgres {
    client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS wbench CASCADE;
             CREATE SCHEMA wbench;
             {tables}
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA wbench;"
        ))
        .await
        .expect("prepare");
    Streamgres::start(
        Config::new(dsn)
            .schemas(["wbench"])
            .max_memory(2 << 30)
            .read_wait(Duration::from_secs(60)),
    )
    .await
    .expect("start")
}

async fn next(changes: &mut Changes) -> Event {
    tokio::time::timeout(EVENT_WAIT, changes.next())
        .await
        .expect("an event in time")
        .expect("open")
        .expect("no error")
}

fn int8(bytes: Option<&[u8]>) -> i64 {
    i64::from_be_bytes(bytes.expect("not null").try_into().expect("int8"))
}

/// Whether `event` shows row `id` with value `v` in column 1.
fn shows(event: &Event, id: i64, v: i64) -> bool {
    event.changes().iter().any(|change| match change {
        Change::Entered { row, .. } | Change::Changed { new: row, .. } => {
            int8(row.bytes(0)) == id && int8(row.bytes(1)) == v
        }
        Change::Left { .. } => false,
    })
}

/// Waits until some event on `changes` shows row `id` at `v`, returning the events taken.
async fn until_shown(changes: &mut Changes, id: i64, v: i64) -> usize {
    let mut events = 0;
    loop {
        events += 1;
        if shows(&next(changes).await, id, v) {
            return events;
        }
    }
}

/// p50 and p99 of `samples`, in milliseconds.
fn percentiles(samples: &mut [Duration]) -> (f64, f64) {
    samples.sort_unstable();
    let at = |q: f64| {
        let index = ((samples.len() as f64 - 1.0) * q).round() as usize;
        samples[index].as_secs_f64() * 1000.0
    };
    (at(0.50), at(0.99))
}

fn print_table(header: &[&str], rows: &[Vec<String>]) {
    let widths: Vec<usize> = (0..header.len())
        .map(|c| {
            rows.iter()
                .map(|r| r[c].len())
                .chain([header[c].len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let line = |cells: Vec<String>| {
        cells
            .iter()
            .zip(&widths)
            .map(|(cell, width)| format!("{cell:>width$}"))
            .collect::<Vec<_>>()
            .join("  ")
    };
    println!("{}", line(header.iter().map(|h| (*h).to_owned()).collect()));
    for row in rows {
        println!("{}", line(row.clone()));
    }
}

/// A small seeded generator, so runs repeat.
struct Seeded(u64);

impl Seeded {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// Sequential updates of random rows, each waited for on `changes`; latencies in commit order.
async fn sequential(
    client: &tokio_postgres::Client,
    changes: &mut Changes,
    table: &str,
    rows: u64,
    random: &mut Seeded,
    version: &mut i64,
) -> Vec<Duration> {
    let mut latencies = Vec::with_capacity(SEQUENTIAL);
    for _ in 0..SEQUENTIAL {
        let id = i64::try_from(1 + random.below(rows)).expect("small");
        *version += 1;
        let started = Instant::now();
        client
            .batch_execute(&format!(
                "UPDATE wbench.{table} SET v = {version} WHERE id = {id}"
            ))
            .await
            .expect("update");
        until_shown(changes, id, *version).await;
        latencies.push(started.elapsed());
    }
    latencies
}

/// Scenario A: one Watch over the whole table as it grows.
async fn view_size(dsn: &str, client: &tokio_postgres::Client) {
    println!("\n== A. view size: one Watch over every row, single-row updates ==");
    let mut table = Vec::new();
    for rows in [1_000u64, 10_000, 50_000] {
        let lib = fresh(
            dsn,
            client,
            &format!(
                "CREATE TABLE wbench.items (id int8 PRIMARY KEY, v int8 NOT NULL);
                 INSERT INTO wbench.items SELECT g, 0 FROM generate_series(1, {rows}) g;"
            ),
        )
        .await;
        let started = Instant::now();
        let mut changes = lib
            .on_change(Sql::new(r#"SELECT "id", "v" FROM "wbench"."items""#))
            .await
            .expect("watch");
        assert_eq!(next(&mut changes).await.len() as u64, rows);
        let snapshot = started.elapsed();
        let mut random = Seeded(0x5eed);
        let mut version = 0;
        let mut latencies = sequential(
            client,
            &mut changes,
            "items",
            rows,
            &mut random,
            &mut version,
        )
        .await;
        let (p50, p99) = percentiles(&mut latencies);
        let (burst, events) = burst(client, &mut changes, rows, &mut random, &mut version).await;
        let memory = lib.status().memory_bytes;
        table.push(vec![
            rows.to_string(),
            format!("{:.0}", snapshot.as_secs_f64() * 1000.0),
            format!("{p50:.2}"),
            format!("{p99:.2}"),
            format!("{:.0}", (BURST + 1) as f64 / burst.as_secs_f64()),
            events.to_string(),
            format!("{:.1}", memory as f64 / (1 << 20) as f64),
        ]);
        lib.shutdown().await;
    }
    print_table(
        &[
            "rows",
            "snapshot ms",
            "p50 ms",
            "p99 ms",
            "burst commits/s",
            "burst events",
            "memory MiB",
        ],
        &table,
    );
}

/// Commits `BURST` updates without waiting, then a marker; how long until the marker shows, and in how many events.
async fn burst(
    client: &tokio_postgres::Client,
    changes: &mut Changes,
    rows: u64,
    random: &mut Seeded,
    version: &mut i64,
) -> (Duration, usize) {
    let started = Instant::now();
    for _ in 0..BURST {
        let id = 1 + random.below(rows);
        *version += 1;
        client
            .batch_execute(&format!(
                "UPDATE wbench.items SET v = {version} WHERE id = {id}"
            ))
            .await
            .expect("update");
    }
    *version += 1;
    client
        .batch_execute(&format!(
            "UPDATE wbench.items SET v = {version} WHERE id = 1"
        ))
        .await
        .expect("marker");
    let events = until_shown(changes, 1, *version).await;
    (started.elapsed(), events)
}

/// Scenario B: many small Watches, one write touching one of them.
async fn watch_count(dsn: &str, client: &tokio_postgres::Client) {
    println!("\n== B. Watch count: K Watches of 10 rows each, single-row updates to one ==");
    let mut table = Vec::new();
    for watches in [10u64, 100, 1_000] {
        let rows = watches * 10;
        let lib = fresh(
            dsn,
            client,
            &format!(
                "CREATE TABLE wbench.items (id int8 PRIMARY KEY, desk int8 NOT NULL, v int8 NOT NULL);
                 INSERT INTO wbench.items SELECT g, (g - 1) / 10, 0 FROM generate_series(1, {rows}) g;"
            ),
        )
        .await;
        let started = Instant::now();
        let mut subscriptions = Vec::new();
        for desk in 0..watches {
            let sql = Sql::new(r#"SELECT "id", "v" FROM "wbench"."items" WHERE "desk" = $1"#)
                .bind(i64::try_from(desk).expect("small"));
            let mut changes = lib.on_change(sql).await.expect("watch");
            next(&mut changes).await;
            subscriptions.push(changes);
        }
        let registered = started.elapsed();
        let mut random = Seeded(0x5eed);
        let mut latencies = Vec::new();
        for version in 1..=SEQUENTIAL as i64 {
            let id = i64::try_from(1 + random.below(rows)).expect("small");
            let desk = usize::try_from((id - 1) / 10).expect("small");
            let started = Instant::now();
            client
                .batch_execute(&format!(
                    "UPDATE wbench.items SET v = {version} WHERE id = {id}"
                ))
                .await
                .expect("update");
            until_shown(&mut subscriptions[desk], id, version).await;
            latencies.push(started.elapsed());
        }
        let (p50, p99) = percentiles(&mut latencies);
        table.push(vec![
            watches.to_string(),
            format!("{:.2}", registered.as_secs_f64() * 1000.0 / watches as f64),
            format!("{p50:.2}"),
            format!("{p99:.2}"),
        ]);
        lib.shutdown().await;
    }
    print_table(
        &["watches", "subscribe ms each", "p50 ms", "p99 ms"],
        &table,
    );
}

/// Scenario C: one Watch with many subscribers; the latency is until the last has the event.
async fn subscriber_count(dsn: &str, client: &tokio_postgres::Client) {
    println!("\n== C. subscribers: one Watch of 1000 rows, S subscribers, single-row updates ==");
    let mut table = Vec::new();
    for subscribers in [1usize, 100, 1_000] {
        let lib = fresh(
            dsn,
            client,
            "CREATE TABLE wbench.items (id int8 PRIMARY KEY, v int8 NOT NULL);
             INSERT INTO wbench.items SELECT g, 0 FROM generate_series(1, 1000) g;",
        )
        .await;
        let mut all = Vec::new();
        for _ in 0..subscribers {
            let mut changes = lib
                .on_change(Sql::new(r#"SELECT "id", "v" FROM "wbench"."items""#))
                .await
                .expect("watch");
            next(&mut changes).await;
            all.push(changes);
        }
        let mut random = Seeded(0x5eed);
        let mut latencies = Vec::new();
        for version in 1..=50i64 {
            let id = i64::try_from(1 + random.below(1000)).expect("small");
            let started = Instant::now();
            client
                .batch_execute(&format!(
                    "UPDATE wbench.items SET v = {version} WHERE id = {id}"
                ))
                .await
                .expect("update");
            for changes in &mut all {
                until_shown(changes, id, version).await;
            }
            latencies.push(started.elapsed());
        }
        let (p50, p99) = percentiles(&mut latencies);
        table.push(vec![
            subscribers.to_string(),
            format!("{p50:.2}"),
            format!("{p99:.2}"),
        ]);
        lib.shutdown().await;
    }
    print_table(&["subscribers", "p50 ms (all)", "p99 ms (all)"], &table);
}

/// Scenario D: a join of 10 000 tickets over 100 desks; renaming a desk changes 100 rows.
async fn join_fan_out(dsn: &str, client: &tokio_postgres::Client) {
    println!("\n== D. join: 10000 tickets INNER JOIN 100 desks, one Watch over every row ==");
    let lib = fresh(
        dsn,
        client,
        "CREATE TABLE wbench.desks (id int8 PRIMARY KEY, name text NOT NULL);
         CREATE TABLE wbench.items (id int8 PRIMARY KEY, desk int8 NOT NULL, v int8 NOT NULL);
         INSERT INTO wbench.desks SELECT g, 'desk' || g FROM generate_series(0, 99) g;
         INSERT INTO wbench.items SELECT g, g % 100, 0 FROM generate_series(1, 10000) g;",
    )
    .await;
    let started = Instant::now();
    let mut changes = lib
        .on_change(Sql::new(
            r#"SELECT "items"."id", "items"."v", "desks"."name" FROM "wbench"."items" INNER JOIN "wbench"."desks" ON "desks"."id" = "items"."desk""#,
        ))
        .await
        .expect("watch");
    assert_eq!(next(&mut changes).await.len(), 10_000);
    let snapshot = started.elapsed();
    let mut random = Seeded(0x5eed);
    let mut version = 0;
    let mut row_latencies = sequential(
        client,
        &mut changes,
        "items",
        10_000,
        &mut random,
        &mut version,
    )
    .await;
    let mut fan_latencies = Vec::new();
    for round in 0..50 {
        let desk = random.below(100);
        let started = Instant::now();
        client
            .batch_execute(&format!(
                "UPDATE wbench.desks SET name = 'renamed{round}' WHERE id = {desk}"
            ))
            .await
            .expect("rename");
        loop {
            let event = next(&mut changes).await;
            if event.len() >= 100 {
                break;
            }
        }
        fan_latencies.push(started.elapsed());
    }
    let (row50, row99) = percentiles(&mut row_latencies);
    let (fan50, fan99) = percentiles(&mut fan_latencies);
    print_table(
        &[
            "snapshot ms",
            "row p50 ms",
            "row p99 ms",
            "rename p50 ms",
            "rename p99 ms",
        ],
        &[vec![
            format!("{:.0}", snapshot.as_secs_f64() * 1000.0),
            format!("{row50:.2}"),
            format!("{row99:.2}"),
            format!("{fan50:.2}"),
            format!("{fan99:.2}"),
        ]],
    );
    lib.shutdown().await;
}
