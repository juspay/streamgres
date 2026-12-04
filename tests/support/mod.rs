//! Helpers shared by the test binaries: `#[path = "../support/mod.rs"] mod support;` (with `#[macro_use]` for `row!`).

/// The live Postgres DSN from `STREAMGRES_PG_DSN`, or `None` after a note naming what is skipped.
#[allow(dead_code)]
pub fn pg_dsn(skipped: &str) -> Option<String> {
    let dsn = std::env::var("STREAMGRES_PG_DSN").ok();
    if dsn.is_none() {
        eprintln!("STREAMGRES_PG_DSN not set: {skipped} skipped");
    }
    dsn
}

/// A row as `(column, value)` pairs with every value converted: `row!["id" => "t1", "createdAt" => 100]`.
#[allow(unused_macros)]
macro_rules! row {
    ($($column:expr => $value:expr),* $(,)?) => {
        &[$(($column, ::streamgres::model::Value::from($value))),*][..]
    };
}
