//! The Diesel read path under load and failure, against a live Postgres: async and `.wait()` readers at once while
//! transfers land, the replication connection killed, every Streamgres connection killed, and shutdown under load.
//!
//! Set `STREAMGRES_PG_DSN`; without it every test here is skipped. The tests kill backends, so they run one at a time.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use diesel::prelude::*;
use streamgres::diesel::LoadLive;
use streamgres::{Config, Served, Streamgres, Ttl};

diesel::table! {
    diesel_stress.t (id) {
        id -> Int8,
        grp -> Int8,
        v -> Int8,
    }
}

const SCHEMA: &str = "diesel_stress";
const PER_GROUP: i64 = 20;
const GROUPS: i64 = 10;
const GROUP_SUM: i64 = PER_GROUP * 100;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone, PartialEq, Queryable, Selectable)]
#[diesel(table_name = t)]
struct Item {
    id: i64,
    grp: i64,
    v: i64,
}

fn dsn() -> Option<String> {
    support::pg_dsn("Diesel stress scenarios")
}

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

async fn prepare(dsn: &str, fallback: bool) -> Streamgres {
    admin(dsn)
        .await
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {SCHEMA} CASCADE;
             CREATE SCHEMA {SCHEMA};
             CREATE TABLE {SCHEMA}.t (id int8 PRIMARY KEY, grp int8 NOT NULL, v int8 NOT NULL);
             INSERT INTO {SCHEMA}.t SELECT i, i / {PER_GROUP}, 100 FROM generate_series(0, {} - 1) i;
             DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
             ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA {SCHEMA};",
            GROUPS * PER_GROUP
        ))
        .await
        .expect("prepare");
    Streamgres::start(
        Config::new(dsn)
            .schemas([SCHEMA])
            .fallback_to_postgres(fallback),
    )
    .await
    .expect("start")
}

async fn clean(dsn: &str) {
    admin(dsn)
        .await
        .batch_execute(&format!("DROP SCHEMA IF EXISTS {SCHEMA} CASCADE;"))
        .await
        .expect("clean up");
}

type OfGroup = diesel::dsl::Select<
    diesel::dsl::Order<diesel::dsl::Filter<t::table, diesel::dsl::Eq<t::grp, i64>>, t::id>,
    diesel::dsl::AsSelect<Item, diesel::pg::Pg>,
>;

fn of_group(grp: i64) -> OfGroup {
    t::table
        .filter(t::grp.eq(grp))
        .order(t::id)
        .select(Item::as_select())
}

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

async fn transfer(client: &tokio_postgres::Client, rng: &mut Lcg) {
    let grp = rng.next(GROUPS);
    let from = grp * PER_GROUP + rng.next(PER_GROUP);
    let to = grp * PER_GROUP + rng.next(PER_GROUP);
    client
        .batch_execute(&format!(
            "BEGIN; UPDATE {SCHEMA}.t SET v = v - 1 WHERE id = {from}; UPDATE {SCHEMA}.t SET v = v + 1 WHERE id = {to}; COMMIT;"
        ))
        .await
        .expect("transfer");
}

#[derive(Default)]
struct Seen {
    reads: AtomicU64,
    memory: AtomicU64,
    errors: AtomicU64,
    torn: AtomicU64,
    first_error: std::sync::Mutex<Option<String>>,
}

impl Seen {
    fn record(&self, grp: i64, read: QueryResult<Vec<Item>>, served: Option<Served>) {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if served == Some(Served::Memory) {
            self.memory.fetch_add(1, Ordering::Relaxed);
        }
        match read {
            Ok(items) => {
                let sum: i64 = items.iter().map(|item| item.v).sum();
                if items.len() as i64 != PER_GROUP
                    || sum != GROUP_SUM
                    || items.iter().any(|item| item.grp != grp)
                {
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

type Handles = (
    Vec<tokio::task::JoinHandle<()>>,
    Vec<std::thread::JoinHandle<()>>,
);

/// Async Diesel readers and synchronous `.wait()` threads, until `stop`.
fn readers(
    lib: &Streamgres,
    tasks: usize,
    threads: usize,
    seen: &Arc<Seen>,
    stop: &Arc<AtomicBool>,
) -> Handles {
    let spawned = (0..tasks)
        .map(|task| {
            let (lib, seen, stop) = (lib.clone(), seen.clone(), stop.clone());
            tokio::spawn(async move {
                let mut rng = Lcg(task as u64 + 1);
                while !stop.load(Ordering::Relaxed) {
                    let grp = rng.next(GROUPS);
                    let (read, trace) = of_group(grp).load_live::<Item>(&lib).with_trace().await;
                    seen.record(grp, read, trace.map(|trace| trace.served));
                    // A memory hit is ready at once and never yields, so the readers give the writer a turn.
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    let blocking = (0..threads)
        .map(|thread| {
            let (lib, seen, stop) = (lib.clone(), seen.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut rng = Lcg(1000 + thread as u64);
                while !stop.load(Ordering::Relaxed) {
                    let grp = rng.next(GROUPS);
                    let (read, trace) = of_group(grp)
                        .load_live::<Item>(&lib)
                        .ttl(Ttl::Forever)
                        .with_trace()
                        .wait();
                    seen.record(grp, read, trace.map(|trace| trace.served));
                }
            })
        })
        .collect();
    (spawned, blocking)
}

/// Stops the readers when dropped, so a failed assertion never leaves them spinning.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

async fn stop_readers(stop: &AtomicBool, (tasks, threads): Handles) {
    stop.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await.expect("a reader task panicked");
    }
    for thread in threads {
        tokio::task::spawn_blocking(move || thread.join().expect("a reader thread panicked"))
            .await
            .unwrap();
    }
}

/// Every group from memory equals Postgres now.
async fn converged(lib: &Streamgres, dsn: &str, limit: Duration) {
    let client = admin(dsn).await;
    let deadline = Instant::now() + limit;
    for grp in 0..GROUPS {
        loop {
            let truth: Vec<Item> = client
                .query(
                    &format!("SELECT id, grp, v FROM {SCHEMA}.t WHERE grp = $1 ORDER BY id"),
                    &[&grp],
                )
                .await
                .unwrap()
                .iter()
                .map(|row| Item {
                    id: row.get(0),
                    grp: row.get(1),
                    v: row.get(2),
                })
                .collect();
            let (read, trace) = of_group(grp).load_live::<Item>(lib).with_trace().await;
            let served = trace.map(|trace| trace.served);
            if served == Some(Served::Memory) && read.as_ref().is_ok_and(|items| *items == truth) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "group {grp} never converged: {served:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn diesel_readers_and_a_writer_never_see_a_torn_transaction() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, false).await;
    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicBool::new(false));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, 32, 4, &seen, &stop);
    let writer = admin(&dsn).await;
    let mut rng = Lcg(42);
    for _ in 0..1500 {
        transfer(&writer, &mut rng).await;
    }
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("diesel concurrent"));
    eprintln!("status: {:?}", lib.status());
    assert_eq!(
        seen.errors.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("diesel")
    );
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("diesel")
    );
    assert!(seen.memory.load(Ordering::Relaxed) > 0);
    converged(&lib, &dsn, Duration::from_secs(10)).await;
    lib.shutdown().await;
    clean(&dsn).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn diesel_reads_survive_killed_connections() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, false).await;
    converged(&lib, &dsn, Duration::from_secs(10)).await;
    let client = admin(&dsn).await;
    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicBool::new(false));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, 16, 2, &seen, &stop);
    let mut rng = Lcg(5);

    // The replication connection alone, twice.
    for round in 1..=2 {
        let slot = lib.status().slot.expect("a slot");
        let deadline = Instant::now() + Duration::from_secs(20);
        let pid = loop {
            let pid: Option<i32> = client
                .query_opt(
                    "SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .await
                .unwrap()
                .and_then(|row| row.get(0));
            if let Some(pid) = pid {
                break pid;
            }
            assert!(Instant::now() < deadline, "no active slot");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        client
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        for _ in 0..50 {
            transfer(&client, &mut rng).await;
        }
        converged(&lib, &dsn, Duration::from_secs(30)).await;
        eprintln!("round {round}: caught up; status {:?}", lib.status());
    }
    // Then every Streamgres session at once.
    client
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE pid <> pg_backend_pid() AND datname = current_database() AND backend_type IN ('client backend', 'walsender')",
            &[],
        )
        .await
        .unwrap();
    for _ in 0..50 {
        transfer(&client, &mut rng).await;
    }
    converged(&lib, &dsn, Duration::from_secs(30)).await;
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("diesel with killed connections"));
    eprintln!("status: {:?}", lib.status());
    assert_eq!(
        seen.torn.load(Ordering::Relaxed),
        0,
        "{}",
        seen.report("diesel kill")
    );
    converged(&lib, &dsn, Duration::from_secs(20)).await;
    lib.shutdown().await;
    clean(&dsn).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn diesel_shutdown_under_load_hands_reads_to_postgres() {
    let Some(dsn) = dsn() else { return };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, true).await;
    converged(&lib, &dsn, Duration::from_secs(10)).await;
    let seen = Arc::new(Seen::default());
    let stop = Arc::new(AtomicBool::new(false));
    let _stop = StopOnDrop(stop.clone());
    let handles = readers(&lib, 16, 2, &seen, &stop);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let took = Instant::now();
    tokio::time::timeout(Duration::from_secs(30), lib.shutdown())
        .await
        .expect("shutdown finishes");
    eprintln!("diesel shutdown under load took {:?}", took.elapsed());
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop_readers(&stop, handles).await;
    eprintln!("{}", seen.report("diesel shutdown under load"));
    let (read, trace) = of_group(0).load_live::<Item>(&lib).with_trace().await;
    assert_eq!(trace.expect("a trace").served, Served::Postgres);
    assert_eq!(read.expect("Postgres answers").len() as i64, PER_GROUP);
    let waited: Vec<Item> = of_group(1)
        .load_live(&lib)
        .wait()
        .expect("a waited read after shutdown");
    assert_eq!(waited.len() as i64, PER_GROUP);
    assert_eq!(seen.torn.load(Ordering::Relaxed), 0);
    clean(&dsn).await;
}
