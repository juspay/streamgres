//! Values served from memory are the bytes Postgres sends, and compare as Postgres compares them.

#[path = "../support/mod.rs"]
mod support;

use std::time::{Duration, Instant};
use streamgres::{Config, Param, Rows, Served, Sql, Streamgres};
use tokio_postgres::types::{FromSql, Type};

// Each test owns a schema, but they share the publication, so they run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const PUBLICATION: &str = "DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;";

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls).await.expect("connect");
    tokio::spawn(connection);
    client
}

async fn prepare(dsn: &str, schema: &str, tables: &str) -> Streamgres {
    let sql = format!(
        "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}; {tables} {PUBLICATION}
         ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA {schema};"
    );
    admin(dsn).await.batch_execute(&sql).await.expect("prepare");
    let config = Config::new(dsn).schemas([schema]).start_timeout(Duration::from_secs(10));
    Streamgres::start(config).await.expect("start")
}

async fn clean(lib: Streamgres, dsn: &str, schema: &str) {
    lib.shutdown().await;
    let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE;");
    admin(dsn).await.batch_execute(&sql).await.expect("clean up");
}

// Postgres's binary form of a value, whatever its type: the oracle memory must match.
struct Wire(Vec<u8>);

impl<'a> FromSql<'a> for Wire {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Wire(raw.to_vec()))
    }
    fn accepts(_: &Type) -> bool {
        true
    }
}

type Table = Vec<Vec<Option<Vec<u8>>>>;

// What Postgres itself returns for `sql`, every column in binary.
async fn postgres(dsn: &str, sql: &str) -> Table {
    let rows = admin(dsn).await.query(sql, &[]).await.expect("postgres read");
    rows.iter()
        .map(|row| (0..row.len()).map(|c| row.get::<_, Option<Wire>>(c).map(|wire| wire.0)).collect())
        .collect()
}

fn table(rows: &Rows) -> Table {
    rows.iter()
        .map(|row| (0..rows.columns().len()).map(|c| row.bytes(c).map(<[u8]>::to_vec)).collect())
        .collect()
}

// Reads until memory answers with `expected`, for at most ten seconds.
async fn until_memory(lib: &Streamgres, sql: Sql, expected: &Table) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (rows, trace) = lib.load_live(sql.clone()).with_trace().await;
        let rows = table(&rows.expect("read"));
        if trace.served == Served::Memory && rows == *expected {
            return;
        }
        assert!(Instant::now() < deadline, "memory never answered as Postgres does: {trace}\n memory  {rows:?}\n postgres {expected:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// A value bound in the binary form Postgres gave for it.
struct Raw(u32, Vec<u8>);

impl Param for Raw {
    fn encode(self) -> (u32, Option<Vec<u8>>) {
        (self.0, Some(self.1))
    }
}

const NUMERICS: &str = "CREATE TABLE {s}.amounts (id int8 PRIMARY KEY, n numeric(12,2), big numeric);
     INSERT INTO {s}.amounts VALUES
       (1, 1.10, 123456789012345678901234567890.123456789),
       (2, -0.50, 0.00001000),
       (3, 0, 'NaN'),
       (4, NULL, 'Infinity'),
       (5, 7, '-Infinity'),
       (6, 0.30, 0.3),
       (7, 0.30, 0.30000000000000001);";

fn numerics(schema: &str) -> String {
    NUMERICS.replace("{s}", schema)
}

// Scale, NaN and the infinities survive the load and the feed byte for byte.
#[tokio::test(flavor = "multi_thread")]
async fn numerics_are_served_as_postgres_sends_them() {
    let Some(dsn) = support::pg_dsn("values scenario") else { return };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, "val_num", &numerics("val_num")).await;
    let sql = "SELECT id, n, big FROM val_num.amounts ORDER BY id";
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    let write = "INSERT INTO val_num.amounts VALUES (8, -123.45, -0.000000001); UPDATE val_num.amounts SET big = 10.100 WHERE id = 2; UPDATE val_num.amounts SET big = 0.300 WHERE id = 6;";
    admin(&dsn).await.batch_execute(write).await.expect("write");
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    clean(lib, &dsn, "val_num").await;
}

// 0.3 and 0.30000000000000001 are one float but two numerics.
#[tokio::test(flavor = "multi_thread")]
async fn numeric_equality_tells_apart_what_a_float_cannot() {
    let Some(dsn) = support::pg_dsn("values scenario") else { return };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, "val_eq", &numerics("val_eq")).await;
    let sql = "SELECT id FROM val_eq.amounts WHERE big = 0.3";
    let expected = postgres(&dsn, sql).await;
    assert_eq!(expected.len(), 1);
    until_memory(&lib, Sql::new(sql), &expected).await;
    clean(lib, &dsn, "val_eq").await;
}

// NaN sorts above every number and the infinities at the ends, as in Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn numeric_ranges_and_order_follow_postgres() {
    let Some(dsn) = support::pg_dsn("values scenario") else { return };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, "val_ord", &numerics("val_ord")).await;
    for sql in [
        "SELECT id FROM val_ord.amounts ORDER BY big, id",
        "SELECT id FROM val_ord.amounts ORDER BY big DESC, id LIMIT 3",
        "SELECT id FROM val_ord.amounts WHERE big > 0.3 ORDER BY id",
        "SELECT id FROM val_ord.amounts WHERE n BETWEEN -1 AND 1 ORDER BY id",
    ] {
        until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    }
    clean(lib, &dsn, "val_ord").await;
}

// A numeric bind is compared by its value, whatever its scale.
#[tokio::test(flavor = "multi_thread")]
async fn a_numeric_bind_compares_by_value() {
    let Some(dsn) = support::pg_dsn("values scenario") else { return };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, "val_bind", &numerics("val_bind")).await;
    let bound = postgres(&dsn, "SELECT 1.1000::numeric").await;
    let bytes = bound[0][0].clone().expect("a value");
    let sql = "SELECT id FROM val_bind.amounts WHERE n = $1";
    let expected = postgres(&dsn, "SELECT id FROM val_bind.amounts WHERE n = 1.1000").await;
    assert_eq!(expected.len(), 1);
    until_memory(&lib, Sql::new(sql).bind(Raw(1700, bytes)), &expected).await;
    clean(lib, &dsn, "val_bind").await;
}
