//! The raw-SQL read path under load and failure, against a live Postgres: many readers at once while writes land,
//! the replication connection killed, the slot dropped, Streamgres's own connections killed, Postgres restarted,
//! shutdown under load, and every public setting and method.
//!
//! Set `STREAMGRES_PG_DSN`; without it every test here is skipped. Set `STREAMGRES_PG_RESTART_CMD`
//! (for example `podman restart sg-test-pg`) to also run the Postgres restart test.
//! The tests kill backends in the shared database, so they run one at a time.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use streamgres::{Config, Error, Rows, Served, Sql, Streamgres, Ttl};

/// Rows per group; groups keep a fixed sum that transfers inside one transaction never change.
const PER_GROUP: i64 = 20;
const GROUPS: i64 = 10;
const START_VALUE: i64 = 100;
const GROUP_SUM: i64 = PER_GROUP * START_VALUE;

/// One test at a time: the crash tests kill backends every other test would see.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn dsn() -> Option<String> {
    support::pg_dsn("stress scenarios")
}

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

/// A fresh schema with `t (id, grp, v)`: `GROUPS` groups of `PER_GROUP` rows, each `START_VALUE`.
async fn prepare(dsn: &str, schema: &str) {
    admin(dsn)
        .await
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE;
             CREATE SCHEMA {schema};
             CREATE TABLE {schema}.t (id int8 PRIMARY KEY, grp int8 NOT NULL, v int8 NOT NULL);
             INSERT INTO {schema}.t SELECT i, i / {PER_GROUP}, {START_VALUE} FROM generate_series(0, {} - 1) i;
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA {schema};",
            GROUPS * PER_GROUP
        ))
        .await
        .expect("prepare");
}

async fn clean(dsn: &str, schema: &str) {
    admin(dsn)
        .await
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE;"))
        .await
        .expect("clean up");
}

fn group(schema: &str, grp: i64) -> Sql {
    Sql::new(format!(
        "SELECT id, v FROM {schema}.t WHERE grp = $1 ORDER BY id"
    ))
    .bind(grp)
}

fn int8(rows: &Rows, row: usize, column: usize) -> i64 {
    i64::from_be_bytes(
        rows.row(row)
            .and_then(|row| row.bytes(column))
            .expect("a value")
            .try_into()
            .expect("eight bytes"),
    )
}

fn values(rows: &Rows) -> Vec<(i64, i64)> {
    (0..rows.len())
        .map(|row| (int8(rows, row, 0), int8(rows, row, 1)))
        .collect()
}

/// A small deterministic generator, so the tests need no random crate.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, below: i64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % below as u64) as i64
    }
}

/// One transfer inside a group in one transaction: the group's sum never changes.
async fn transfer(client: &tokio_postgres::Client, schema: &str, rng: &mut Lcg) {
    let grp = rng.next(GROUPS);
    let from = grp * PER_GROUP + rng.next(PER_GROUP);
    let to = grp * PER_GROUP + rng.next(PER_GROUP);
    client
        .batch_execute(&format!(
            "BEGIN; UPDATE {schema}.t SET v = v - 1 WHERE id = {from}; UPDATE {schema}.t SET v = v + 1 WHERE id = {to}; COMMIT;"
        ))
        .await
        .expect("transfer");
}

/// What the readers saw.
#[derive(Default)]
struct Seen {
    reads: AtomicU64,
    memory: AtomicU64,
    errors: AtomicU64,
    torn: AtomicU64,
    first_error: std::sync::Mutex<Option<String>>,
}

impl Seen {
    fn record(&self, read: Result<Rows, Error>, served: Option<Served>) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if served == Some(Served::Memory) {
            self.memory.fetch_add(1, Ordering::Relaxed);
        }
        match read {
            Ok(rows) => {
                let sum: i64 = values(&rows).iter().map(|(_, v)| v).sum();
                if rows.len() as i64 != PER_GROUP || sum != GROUP_SUM {
                    self.torn.fetch_add(1, Ordering::Relaxed);
                }
            }
            Err(error) => {
                self.errors.fetch_add(1, Ordering::Relaxed);
                self.first_error
                    .lock()
                    .unwrap()
                    .get_or_insert_with(|| error.to_string());
            }
        }
    }

    fn report(&self, name: &str) -> String {
        format!(
            "{name}: {} reads, {} from memory, {} errors, {} torn (first error: {:?})",
            self.reads.load(Ordering::Relaxed),
            self.memory.load(Ordering::Relaxed),
            self.errors.load(Ordering::Relaxed),
            self.torn.load(Ordering::Relaxed),
            self.first_error.lock().unwrap()
        )
    }
}

/// Async readers and `.wait()` threads reading every group until `stop` is set.
fn readers(
    lib: &Streamgres,
    schema: &str,
    tasks: usize,
    threads: usize,
    seen: &Arc<Seen>,
    stop: &Arc<AtomicUsize>,
) -> (
    Vec<tokio::task::JoinHandle<()>>,
    Vec<std::thread::JoinHandle<()>>,
) {
    let spawned = (0..tasks)
        .map(|task| {
            let (lib, schema, seen, stop) =
                (lib.clone(), schema.to_owned(), seen.clone(), stop.clone());
            tokio::spawn(async move {
                let mut rng = Lcg(task as u64 + 1);
                while stop.load(Ordering::Relaxed) == 0 {
                    let (read, trace) = lib
                        .load_live(group(&schema, rng.next(GROUPS)))
                        .with_trace()
                        .await;
                    seen.record(read, Some(trace.served));
                    // A memory hit is ready at once and never yields, so the readers give the writer a turn.
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    let blocking = (0..threads)
        .map(|thread| {
            let (lib, schema, seen, stop) =
                (lib.clone(), schema.to_owned(), seen.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut rng = Lcg(1000 + thread as u64);
                while stop.load(Ordering::Relaxed) == 0 {
                    let (read, trace) = lib
                        .load_live(group(&schema, rng.next(GROUPS)))
                        .with_trace()
                        .wait();
                    seen.record(read, Some(trace.served));
                }
            })
        })
        .collect();
    (spawned, blocking)
}

/// Stops the readers when dropped, so a failed assertion never leaves them spinning.
struct StopOnDrop(Arc<AtomicUsize>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(1, Ordering::Relaxed);
    }
}

async fn stop_readers(
    stop: &AtomicUsize,
    (tasks, threads): (
        Vec<tokio::task::JoinHandle<()>>,
        Vec<std::thread::JoinHandle<()>>,
    ),
) {
    stop.store(1, Ordering::Relaxed);
    for task in tasks {
        task.await.expect("a reader task panicked");
    }
    for thread in threads {
        tokio::task::spawn_blocking(move || thread.join().expect("a reader thread panicked"))
            .await
            .unwrap();
    }
}

/// Every group, from memory, equal to what Postgres holds now, within `limit`.
async fn converged(lib: &Streamgres, dsn: &str, schema: &str, limit: Duration) {
    let client = admin(dsn).await;
    let deadline = Instant::now() + limit;
    for grp in 0..GROUPS {
        loop {
            let truth: Vec<(i64, i64)> = client
                .query(
                    &format!("SELECT id, v FROM {schema}.t WHERE grp = $1 ORDER BY id"),
                    &[&grp],
                )
                .await
                .unwrap()
                .iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect();
            let (read, trace) = lib.load_live(group(schema, grp)).with_trace().await;
            if let Ok(rows) = &read
                && trace.served == Served::Memory
                && values(rows) == truth
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "group {grp} never converged from memory: {trace} {:?}",
                read.map(|rows| values(&rows))
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Until `done` holds of the status, within `limit`.
async fn until_status(
    lib: &Streamgres,
    limit: Duration,
    what: &str,
    done: impl Fn(&streamgres::Status) -> bool,
) {
    let deadline = Instant::now() + limit;
    while !done(&lib.status()) {
        assert!(Instant::now() < deadline, "{what}: {:?}", lib.status());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The pid of the walsender streaming Streamgres's slot, once it is active.
async fn walsender(client: &tokio_postgres::Client, lib: &Streamgres) -> i32 {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(slot) = lib.status().slot
            && let Some(row) = client
                .query_opt(
                    "SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .await
                .unwrap()
            && let Some(pid) = row.get::<_, Option<i32>>(0)
        {
            return pid;
        }
        assert!(Instant::now() < deadline, "the slot never became active");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn start(dsn: &str, schema: &str) -> Streamgres {
    Streamgres::start(Config::new(dsn).schemas([schema]))
        .await
        .expect("start")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_readers_and_a_writer_never_see_a_torn_transaction() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_conc";
    prepare(&dsn, schema).await;
    let lib = start(&dsn, schema).await;

    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicUsize::new(0));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, schema, 32, 4, &seen, &stop);
    let writer = admin(&dsn).await;
    let mut rng = Lcg(42);
    let started = Instant::now();
    for _ in 0..1500 {
        transfer(&writer, schema, &mut rng).await;
    }
    let wrote = started.elapsed();
    stop_readers(&stop, handles).await;
    eprintln!(
        "{} (1500 transfers in {wrote:?})",
        seen.report("concurrent")
    );
    eprintln!("status: {:?}", lib.status());

    assert_eq!(
        seen.errors.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("concurrent")
    );
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("concurrent")
    );
    assert!(
        seen.memory.load(Ordering::Relaxed) > 0,
        "memory never answered"
    );
    converged(&lib, &dsn, schema, Duration::from_secs(10)).await;
    let status = lib.status();
    assert_eq!(status.queries, GROUPS as usize, "one kept query per group");
    assert_eq!(
        (status.fallback_errors, status.unsupported, status.restarts),
        (0, 0, 0)
    );
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_query_read_by_many_callers_at_once_is_kept_once() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_herd";
    prepare(&dsn, schema).await;
    let lib = start(&dsn, schema).await;

    let barrier = Arc::new(tokio::sync::Barrier::new(64));
    let tasks: Vec<_> = (0..64)
        .map(|_| {
            let (lib, barrier) = (lib.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                lib.load_live(group(schema, 3)).with_trace().await
            })
        })
        .collect();
    let mut served = std::collections::HashMap::new();
    for task in tasks {
        let (read, trace) = task.await.unwrap();
        let rows = read.expect("every caller gets the rows");
        assert_eq!(values(&rows).iter().map(|(_, v)| v).sum::<i64>(), GROUP_SUM);
        *served.entry(trace.served).or_insert(0) += 1;
    }
    eprintln!(
        "64 simultaneous first reads served by: {served:?}; status {:?}",
        lib.status()
    );
    until_status(
        &lib,
        Duration::from_secs(10),
        "the query loads once",
        |status| status.queries == 1,
    )
    .await;
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killing_the_replication_connection_under_load_restarts_and_reloads() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_walkill";
    prepare(&dsn, schema).await;
    let lib = start(&dsn, schema).await;
    converged(&lib, &dsn, schema, Duration::from_secs(10)).await;
    let client = admin(&dsn).await;

    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicUsize::new(0));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, schema, 16, 2, &seen, &stop);
    let mut rng = Lcg(7);
    for round in 1..=3 {
        let pid = walsender(&client, &lib).await;
        client
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        // Writes while the engine is down must still arrive.
        for _ in 0..50 {
            transfer(&client, schema, &mut rng).await;
        }
        // The feed reopens the same slot on its own; the writes made meanwhile reaching memory is the recovery.
        converged(&lib, &dsn, schema, Duration::from_secs(30)).await;
        eprintln!("round {round}: caught up; status {:?}", lib.status());
    }
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("walsender killed 3 times"));
    eprintln!("status: {:?}", lib.status());
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("walsender")
    );
    assert_eq!(
        seen.errors.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("walsender")
    );
    converged(&lib, &dsn, schema, Duration::from_secs(20)).await;
    assert_eq!(
        lib.status().queries,
        GROUPS as usize,
        "the kept queries were loaded again"
    );
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn dropping_the_slot_restarts_on_a_new_one_and_catches_up() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_slotdrop";
    prepare(&dsn, schema).await;
    let lib = start(&dsn, schema).await;
    converged(&lib, &dsn, schema, Duration::from_secs(10)).await;
    let client = admin(&dsn).await;
    let old = lib.status().slot.expect("a slot");

    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicUsize::new(0));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, schema, 8, 2, &seen, &stop);
    let pid = walsender(&client, &lib).await;
    client
        .batch_execute(&format!(
            "SELECT pg_terminate_backend({pid});
             DO $$ BEGIN
               FOR i IN 1..100 LOOP
                 BEGIN PERFORM pg_drop_replication_slot('{old}'); EXIT;
                 EXCEPTION WHEN object_in_use THEN PERFORM pg_sleep(0.02); WHEN undefined_object THEN EXIT; END;
               END LOOP;
             END $$;"
        ))
        .await
        .expect("drop the slot");
    let mut rng = Lcg(9);
    for _ in 0..100 {
        transfer(&client, schema, &mut rng).await;
    }
    until_status(
        &lib,
        Duration::from_secs(30),
        "a new engine on a new slot",
        |status| {
            status.running
                && status.restarts >= 1
                && status.slot.as_deref().is_some_and(|slot| slot != old)
        },
    )
    .await;
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("slot dropped"));
    eprintln!("status: {:?}", lib.status());
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("slot")
    );
    assert_eq!(
        seen.errors.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("slot")
    );
    converged(&lib, &dsn, schema, Duration::from_secs(20)).await;
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killing_every_streamgres_connection_is_survived() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_killall";
    prepare(&dsn, schema).await;
    let lib = start(&dsn, schema).await;
    converged(&lib, &dsn, schema, Duration::from_secs(10)).await;
    let client = admin(&dsn).await;

    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicUsize::new(0));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, schema, 8, 2, &seen, &stop);
    let mut rng = Lcg(11);
    for _ in 0..3 {
        // Every other session on the database: the pool, the snapshot and reader connections and the walsender.
        let killed: i64 = client
            .query_one(
                "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
                 WHERE pid <> pg_backend_pid() AND datname = current_database()
                   AND backend_type IN ('client backend', 'walsender')",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        eprintln!("killed {killed} sessions");
        for _ in 0..30 {
            transfer(&client, schema, &mut rng).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    until_status(&lib, Duration::from_secs(30), "running again", |status| {
        status.running
    })
    .await;
    // Fallback reads of a query never seen before need a fresh pool connection.
    let fresh = lib
        .load_live(Sql::new(format!("SELECT count(*) FROM {schema}.t WHERE v >= $1")).bind(0i64))
        .await;
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("all connections killed 3 times"));
    eprintln!("fresh read after: {:?}", fresh.as_ref().map(Rows::len));
    eprintln!("status: {:?}", lib.status());
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("kill all")
    );
    converged(&lib, &dsn, schema, Duration::from_secs(20)).await;
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_postgres_restart_is_survived() {
    let Some(dsn) = dsn() else { return };
    let Ok(command) = std::env::var("STREAMGRES_PG_RESTART_CMD") else {
        eprintln!("STREAMGRES_PG_RESTART_CMD not set: Postgres restart skipped");
        return;
    };
    let _serial = SERIAL.lock().await;
    let schema = "stress_pgrestart";
    prepare(&dsn, schema).await;
    let lib = start(&dsn, schema).await;
    converged(&lib, &dsn, schema, Duration::from_secs(10)).await;

    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicUsize::new(0));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, schema, 8, 2, &seen, &stop);
    let restarted = Instant::now();
    let status = tokio::process::Command::new("sh")
        .args(["-c", &command])
        .status()
        .await
        .expect("restart command");
    assert!(status.success(), "{command} failed");
    // Until Postgres takes connections again.
    let client = loop {
        if let Ok((client, connection)) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await
        {
            tokio::spawn(connection);
            break client;
        }
        assert!(
            restarted.elapsed() < Duration::from_secs(60),
            "Postgres never came back"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    eprintln!("Postgres back after {:?}", restarted.elapsed());
    let mut rng = Lcg(13);
    for _ in 0..50 {
        transfer(&client, schema, &mut rng).await;
    }
    converged(&lib, &dsn, schema, Duration::from_secs(60)).await;
    eprintln!(
        "memory caught up {:?} after the restart began",
        restarted.elapsed()
    );
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("Postgres restarted"));
    eprintln!("status: {:?}", lib.status());
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("restart")
    );
    converged(&lib, &dsn, schema, Duration::from_secs(30)).await;
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn shutdown_under_load_hands_reads_to_postgres() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_shutdown";
    prepare(&dsn, schema).await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas([schema])
            .fallback_to_postgres(true),
    )
    .await
    .expect("start");
    converged(&lib, &dsn, schema, Duration::from_secs(10)).await;

    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicUsize::new(0));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, schema, 16, 2, &seen, &stop);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let took = Instant::now();
    tokio::time::timeout(Duration::from_secs(30), lib.shutdown())
        .await
        .expect("shutdown finishes under load");
    eprintln!("shutdown under load took {:?}", took.elapsed());
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("shutdown under load"));
    let status = lib.status();
    assert!(!status.running);
    let (read, trace) = lib.load_live(group(schema, 0)).with_trace().await;
    eprintln!(
        "a read after shutdown: {trace} -> {:?}",
        read.as_ref().map(Rows::len)
    );
    assert_eq!(trace.served, Served::Postgres);
    assert_eq!(
        read.expect("Postgres answers after shutdown").len() as i64,
        PER_GROUP
    );
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("shutdown")
    );
    // Shutdown twice is harmless.
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn max_memory_evicts_and_reads_stay_correct() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_memory";
    prepare(&dsn, schema).await;
    let limit = 16 << 10;
    let lib = Streamgres::start(Config::new(&dsn).schemas([schema]).max_memory(limit))
        .await
        .expect("start");
    let mut memory = 0;
    for round in 0..5 {
        for grp in 0..GROUPS {
            let (read, trace) = lib.load_live(group(schema, grp)).with_trace().await;
            let rows = read.expect("read");
            assert_eq!(values(&rows).iter().map(|(_, v)| v).sum::<i64>(), GROUP_SUM);
            memory += usize::from(trace.served == Served::Memory);
            if round == 4 {
                assert!(lib.status().memory_bytes <= limit, "{:?}", lib.status());
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let status = lib.status();
    eprintln!("max_memory {limit}: {memory} of 50 reads from memory; status {status:?}");
    assert!(
        status.evicted > 0,
        "nothing evicted under a 16 KiB limit: {status:?}"
    );
    assert!(status.memory_bytes <= limit, "{status:?}");
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn default_ttl_frees_unread_queries_and_a_read_ttl_overrides_it() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_ttl";
    prepare(&dsn, schema).await;
    let lib = Streamgres::start(
        Config::new(&dsn)
            .schemas([schema])
            .default_ttl(Duration::from_secs(1)),
    )
    .await
    .expect("start");
    for grp in 0..3 {
        lib.load_live(group(schema, grp)).await.expect("read");
    }
    lib.load_live(group(schema, 9))
        .ttl(Ttl::Forever)
        .await
        .expect("read");
    lib.load_live(group(schema, 8))
        .ttl(Duration::from_secs(600))
        .await
        .expect("read");
    until_status(
        &lib,
        Duration::from_secs(10),
        "five queries kept",
        |status| status.queries == 5,
    )
    .await;
    let freed = Instant::now();
    until_status(
        &lib,
        Duration::from_secs(15),
        "the 1 s default frees three",
        |status| status.queries == 2,
    )
    .await;
    eprintln!(
        "default ttl 1 s: unread queries freed after {:?}",
        freed.elapsed()
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(lib.status().queries, 2, "Forever and 600 s stay");
    let (_, trace) = lib.load_live(group(schema, 9)).with_trace().await;
    assert_eq!(trace.served, Served::Memory);
    lib.load_live(group(schema, 1))
        .ttl(Ttl::Immediate)
        .await
        .expect("read");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(lib.status().queries, 2, "an Immediate query is freed");
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn one_connection_serves_many_concurrent_fallbacks() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_pool";
    prepare(&dsn, schema).await;
    let lib = Streamgres::start(Config::new(&dsn).schemas([schema]).max_connections(1))
        .await
        .expect("start");
    // Distinct new queries, so each first read goes to Postgres.
    let tasks: Vec<_> = (0..32i64)
        .map(|n| {
            let lib = lib.clone();
            tokio::spawn(async move {
                let sql = Sql::new(format!(
                    "SELECT id FROM {schema}.t WHERE id >= $1 AND id <= {} ORDER BY id",
                    2 * n
                ))
                .bind(n);
                lib.load_live(sql).with_trace().await
            })
        })
        .collect();
    let (mut ok, mut busy, mut other) = (0, 0, Vec::new());
    let took = Instant::now();
    for task in tasks {
        match tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("no hang")
            .unwrap()
        {
            (Ok(_), _) => ok += 1,
            (Err(Error::Busy), _) => busy += 1,
            (Err(error), trace) => other.push(format!("{error} [{trace}]")),
        }
    }
    eprintln!(
        "max_connections(1), 32 concurrent first reads in {:?}: {ok} ok, {busy} busy, other {other:?}",
        took.elapsed()
    );
    eprintln!("status: {:?}", lib.status());
    assert!(other.is_empty(), "{other:?}");
    assert!(ok > 0);
    lib.shutdown().await;
    clean(&dsn, schema).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn start_fails_clearly_on_a_bad_database_url() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    for (what, url) in [
        (
            "a closed port",
            "postgresql://postgres:postgres@127.0.0.1:1/postgres".to_owned(),
        ),
        (
            "a wrong password",
            dsn.replace("postgres:postgres@", "postgres:wrong@"),
        ),
        ("a missing database", format!("{}_missing", dsn)),
        ("not a url", "not a database url".to_owned()),
    ] {
        let took = Instant::now();
        let started = tokio::time::timeout(
            Duration::from_secs(30),
            Streamgres::start(Config::new(url).start_timeout(Duration::from_secs(2))),
        )
        .await
        .expect("start returns");
        match started {
            Ok(lib) => {
                let (read, trace) = lib.load_live(Sql::new("SELECT 1")).with_trace().await;
                eprintln!(
                    "{what}: started degraded in {:?}, running={}, a read: {trace} {read:?}",
                    took.elapsed(),
                    lib.status().running
                );
                // Only a database that may still come up starts degraded.
                assert_eq!(what, "a closed port", "{what} should fail the start");
                lib.shutdown().await;
            }
            Err(error) => {
                eprintln!("{what}: {error} in {:?}", took.elapsed());
                let expected = match what {
                    "a wrong password" => "28P01",
                    "a missing database" => "3D000",
                    _ => "DSN",
                };
                assert!(
                    matches!(&error, Error::Stopped(reason) if reason.contains(expected)),
                    "{what}: {error:?}"
                );
                assert!(
                    took.elapsed() < Duration::from_secs(1),
                    "{what} failed fast"
                );
            }
        }
    }
}

// A column's value in the binary form Postgres sent it.
struct Binary(Option<Vec<u8>>);

impl<'a> tokio_postgres::types::FromSql<'a> for Binary {
    fn from_sql(
        _: &tokio_postgres::types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Binary(Some(raw.to_vec())))
    }
    fn from_sql_null(
        _: &tokio_postgres::types::Type,
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Binary(None))
    }
    fn accepts(_: &tokio_postgres::types::Type) -> bool {
        true
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_bind_type_and_row_accessor_agrees_between_postgres_and_memory() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let schema = "stress_types";
    admin(&dsn)
        .await
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema};
             CREATE TABLE {schema}.k (id int8 PRIMARY KEY, a int2, b int4, c float4, d float8, e bool, f text COLLATE \"C\", g text);
             INSERT INTO {schema}.k VALUES (1, 1, 10, 1.5, 2.5, true, 'x', NULL), (2, 2, 20, 2.5, 3.5, false, 'y', 'z');
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA {schema};"
        ))
        .await
        .unwrap();
    let lib = start(&dsn, schema).await;
    let sql = Sql::new(format!(
        "SELECT id, a, b, c, d, e, f, g FROM {schema}.k WHERE a = $1 AND b = $2 AND c = $3 AND d = $4 AND e = $5 AND f = $6 AND id = $7"
    ))
    .bind(1i16)
    .bind(10i32)
    .bind(1.5f32)
    .bind(2.5f64)
    .bind(true)
    .bind("x")
    .bind(1i64);
    assert!(sql.text().starts_with("SELECT id, a"));
    let strings =
        Sql::new(format!("SELECT id FROM {schema}.k WHERE f = $1")).bind(String::from("y"));
    let none = Sql::new(format!("SELECT id FROM {schema}.k WHERE id = $1")).bind(99i64);

    let (read, trace) = lib.load_live(sql.clone()).with_trace().await;
    assert_eq!(
        trace.served,
        Served::Memory,
        "the first read waits for its rows: {trace}"
    );
    let rows = read.expect("typed read");
    let names: Vec<&str> = rows.columns().iter().map(|column| column.name()).collect();
    assert_eq!(names, ["id", "a", "b", "c", "d", "e", "f", "g"]);
    let oids: Vec<u32> = rows
        .columns()
        .iter()
        .map(|column| column.type_oid())
        .collect();
    assert_eq!(oids, [20, 21, 23, 700, 701, 16, 25, 25]);
    assert_eq!((rows.len(), rows.is_empty()), (1, false));
    assert!(rows.row(0).unwrap().bytes(7).is_none(), "NULL is None");
    assert!(
        rows.row(0).unwrap().bytes(99).is_none(),
        "a missing column is None"
    );
    assert!(rows.row(1).is_none());
    assert_eq!(rows.iter().len(), 1);
    eprintln!("trace from memory prints: {trace}");
    let memory: Vec<Option<Vec<u8>>> = (0..rows.columns().len())
        .map(|c| rows.row(0).unwrap().bytes(c).map(<[u8]>::to_vec))
        .collect();
    let direct = admin(&dsn)
        .await
        .query_one(
            &format!("SELECT id, a, b, c, d, e, f, g FROM {schema}.k WHERE id = 1"),
            &[],
        )
        .await
        .unwrap();
    let postgres: Vec<Option<Vec<u8>>> = (0..direct.len())
        .map(|c| direct.get::<_, Binary>(c).0)
        .collect();
    assert_eq!(
        memory, postgres,
        "Postgres and memory return the same bytes"
    );
    assert_eq!(lib.load_live(strings).await.unwrap().len(), 1);
    assert!(lib.load_live(none).await.unwrap().is_empty());
    lib.shutdown().await;
    admin(&dsn)
        .await
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .unwrap();
}
