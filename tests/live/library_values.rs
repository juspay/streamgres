//! Values served from memory are the bytes Postgres sends, and compare as Postgres compares them.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

#[path = "../support/mod.rs"]
mod support;

use std::time::{Duration, Instant};
use streamgres::{Config, Param, Rows, Served, Sql, Streamgres};
use tokio_postgres::types::{FromSql, Type};

// Each test owns a schema, but they share the publication, so they run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const PUBLICATION: &str = "DO $$ BEGIN CREATE PUBLICATION streamgres; EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;";

async fn admin(dsn: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
}

async fn prepare(dsn: &str, schema: &str, tables: &str) -> Streamgres {
    let sql = format!(
        "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}; {tables} {PUBLICATION}
         ALTER PUBLICATION streamgres ADD TABLES IN SCHEMA {schema};"
    );
    admin(dsn).await.batch_execute(&sql).await.expect("prepare");
    let config = Config::new(dsn)
        .schemas([schema])
        .start_timeout(Duration::from_secs(10));
    Streamgres::start(config).await.expect("start")
}

async fn clean(lib: Streamgres, dsn: &str, schema: &str) {
    lib.shutdown().await;
    let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE;");
    admin(dsn)
        .await
        .batch_execute(&sql)
        .await
        .expect("clean up");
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
    let rows = admin(dsn)
        .await
        .query(sql, &[])
        .await
        .expect("postgres read");
    rows.iter()
        .map(|row| {
            (0..row.len())
                .map(|c| row.get::<_, Option<Wire>>(c).map(|wire| wire.0))
                .collect()
        })
        .collect()
}

fn table(rows: &Rows) -> Table {
    rows.iter()
        .map(|row| {
            (0..rows.columns().len())
                .map(|c| row.bytes(c).map(<[u8]>::to_vec))
                .collect()
        })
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
        assert!(
            Instant::now() < deadline,
            "memory never answered as Postgres does: {trace}\n memory  {rows:?}\n postgres {expected:?}"
        );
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

const NUMERICS: &str =
    "CREATE TABLE {s}.amounts (id int8 PRIMARY KEY, n numeric(12,2), big numeric);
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
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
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
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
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
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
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
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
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

const TIMES: &str = "CREATE TABLE {s}.events (id int8 PRIMARY KEY, at timestamptz, ts timestamp, d date, t time);
     INSERT INTO {s}.events VALUES
       (1, '2026-01-02 03:04:05.123456+00', '2026-01-02 03:04:05.654321', '2026-01-02', '03:04:05.5'),
       (2, 'infinity', '-infinity', 'infinity', '24:00:00'),
       (3, '-infinity', 'infinity', '-infinity', '00:00:00'),
       (4, '0044-03-15 12:00:00+00 BC', '0044-03-15 12:00:00 BC', '4713-01-01 BC', '23:59:59.999999'),
       (5, '294276-12-31 23:59:59.999999+00', '294276-12-31 23:59:59.999999', '5874897-12-31', NULL),
       (6, '2000-01-01 05:29:59.999999+05:30', '1970-01-01 00:00:00.000001', '2000-02-29', '12:00:00'),
       (7, NULL, NULL, NULL, NULL);";

fn times(schema: &str) -> String {
    TIMES.replace("{s}", schema)
}

const FOREIGN_DATES: &str = "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I SET datestyle = %L', current_database(), 'SQL, DMY');
    EXECUTE format('ALTER DATABASE %I SET timezone = %L', current_database(), 'Asia/Kolkata'); END $$;";
const OWN_DATES: &str =
    "DO $$ BEGIN EXECUTE format('ALTER DATABASE %I RESET datestyle', current_database());
    EXECUTE format('ALTER DATABASE %I RESET timezone', current_database()); END $$;";

// Every new session of the database writes dates its own way while this lives; the reset runs even when the test fails.
struct ForeignDates(String);

impl ForeignDates {
    async fn set(dsn: &str) -> Self {
        admin(dsn)
            .await
            .batch_execute(FOREIGN_DATES)
            .await
            .expect("date settings");
        ForeignDates(dsn.to_owned())
    }
}

impl Drop for ForeignDates {
    fn drop(&mut self) {
        let dsn = self.0.clone();
        let reset = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                admin(&dsn)
                    .await
                    .batch_execute(OWN_DATES)
                    .await
                    .expect("reset date settings")
            });
        });
        reset.join().expect("reset thread");
    }
}

// The infinities, BC, the far future, microseconds and 24:00:00 survive the load and the feed byte for byte, whatever the server's date settings.
#[tokio::test(flavor = "multi_thread")]
async fn times_are_served_as_postgres_sends_them() {
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let _dates = ForeignDates::set(&dsn).await;
    let lib = prepare(&dsn, "val_time", &times("val_time")).await;
    let sql = "SELECT id, at, ts, d, t FROM val_time.events ORDER BY id";
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    let write = "INSERT INTO val_time.events VALUES (8, '2026-06-30 23:59:60+00', 'epoch', 'epoch', '24:00:00');
                 UPDATE val_time.events SET at = '-infinity', d = '0001-01-01 BC' WHERE id = 1;
                 UPDATE val_time.events SET t = '00:00:00.000001', ts = '1999-12-31 23:59:59.999999 BC' WHERE id = 6;";
    admin(&dsn).await.batch_execute(write).await.expect("write");
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    clean(lib, &dsn, "val_time").await;
}

// The infinities sort at the ends and 24:00:00 after every other time of day.
#[tokio::test(flavor = "multi_thread")]
async fn time_ranges_and_order_follow_postgres() {
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, "val_tord", &times("val_tord")).await;
    for sql in [
        "SELECT id FROM val_tord.events ORDER BY at, id",
        "SELECT id FROM val_tord.events ORDER BY ts DESC, id",
        "SELECT id FROM val_tord.events ORDER BY d, id LIMIT 4",
        "SELECT id FROM val_tord.events ORDER BY t DESC, id",
        "SELECT id FROM val_tord.events WHERE d IS NOT NULL ORDER BY d DESC, id",
    ] {
        until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    }
    clean(lib, &dsn, "val_tord").await;
}

// A bound time compares with a column of its own type, by Postgres's own value.
#[tokio::test(flavor = "multi_thread")]
async fn time_binds_compare_by_value() {
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let lib = prepare(&dsn, "val_tbind", &times("val_tbind")).await;
    let cases = [
        ("at", "'2000-01-01 00:00:00+00'::timestamptz", 1184),
        ("ts", "'1970-01-01'::timestamp", 1114),
        ("d", "'2000-02-29'::date", 1082),
        ("t", "'23:59:59.999999'::time", 1083),
    ];
    for (column, value, type_oid) in cases {
        let bytes = postgres(&dsn, &format!("SELECT {value}")).await[0][0]
            .clone()
            .expect("a value");
        let sql = format!("SELECT id FROM val_tbind.events WHERE {column} > $1 ORDER BY id");
        let expected = postgres(
            &dsn,
            &format!("SELECT id FROM val_tbind.events WHERE {column} > {value} ORDER BY id"),
        )
        .await;
        until_memory(&lib, Sql::new(sql).bind(Raw(type_oid, bytes)), &expected).await;
    }
    clean(lib, &dsn, "val_tbind").await;
}

// A float4 written after the start arrives as its shortest text, which must widen from the float4 it names, not from the nearest float8.
#[tokio::test(flavor = "multi_thread")]
async fn floats_are_served_as_postgres_sends_them() {
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let tables = "CREATE TABLE val_float.points (id int8 PRIMARY KEY, small float4, big float8);
        INSERT INTO val_float.points VALUES (1, 0.1, 0.1), (2, 'NaN', '-Infinity'), (3, 1e-45, 5e-324), (4, -0.0, 1.7976931348623157e308);";
    let lib = prepare(&dsn, "val_float", tables).await;
    let sql = "SELECT id, small, big FROM val_float.points ORDER BY id";
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    let write = "INSERT INTO val_float.points VALUES (5, 0.1, 0.1), (6, 3.4028235e38, 'NaN'), (7, 1e-45, -0.0);";
    admin(&dsn).await.batch_execute(write).await.expect("write");
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    clean(lib, &dsn, "val_float").await;
}

// A json column is sent as it was written, a jsonb column in its one spelling; both whether the row was loaded or arrived by the feed.
#[tokio::test(flavor = "multi_thread")]
async fn json_is_served_as_postgres_sends_it() {
    let Some(dsn) = support::pg_dsn("values scenario") else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let tables = r#"CREATE TABLE val_json.docs (id int8 PRIMARY KEY, j json, b jsonb);
        INSERT INTO val_json.docs VALUES
          (1, '{"b": 1,   "a": [1, 2.50, "x"]}', '{"b": 1,   "a": [1, 2.50, "x"]}'),
          (2, '{"k": 1, "k": 2}', '{"k": 1, "k": 2}'),
          (3, '"café"', '"café"'),
          (4, 'null', 'null'),
          (5, NULL, NULL);"#;
    let lib = prepare(&dsn, "val_json", tables).await;
    let sql = "SELECT id, j, b FROM val_json.docs ORDER BY id";
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    let write = r#"INSERT INTO val_json.docs VALUES (6, '{ "z" :0, "y":1e3 }', '{ "z" :0, "y":1e3 }');
        UPDATE val_json.docs SET j = '[ 1,2 ]', b = '[ 1,2 ]' WHERE id = 1;"#;
    admin(&dsn).await.batch_execute(write).await.expect("write");
    until_memory(&lib, Sql::new(sql), &postgres(&dsn, sql).await).await;
    clean(lib, &dsn, "val_json").await;
}
