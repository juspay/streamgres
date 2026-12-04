//! A query cache for PostgreSQL that keeps its results correct on its own.
//!
//! Each query read through [`Streamgres::load_live`] is kept in memory as a live result. Streamgres follows
//! Postgres's change feed and applies every committed write to the results it affects, so repeat reads come from
//! memory and there is no invalidation code to write.
//!
//! ```no_run
//! use streamgres::{Config, Sql, Streamgres};
//!
//! # async fn run() -> Result<(), streamgres::Error> {
//! let sg = Streamgres::start(Config::new("postgres://app@localhost/app")).await?;
//!
//! // The first read goes to Postgres; the ones after it come from memory.
//! let rows = sg
//!     .load_live(Sql::new("SELECT id, status FROM tickets WHERE org_id = $1").bind(7i64))
//!     .await?;
//! for row in rows.iter() {
//!     // Cells come in Postgres's binary format; `None` is NULL.
//!     let _id = row.bytes(0);
//! }
//! sg.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! Synchronous code ends the same calls with `.wait()` instead of `.await`; no Tokio runtime is needed.
//!
//! # Setting up PostgreSQL
//!
//! An administrator sets `wal_level = logical` and creates the publication Streamgres streams, once:
//!
//! ```sql
//! CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA public;
//! ```
//!
//! [`Streamgres::start`] returns [`Error::Setup`] with the SQL to run when the publication is missing or does not
//! cover the configured schemas. Streamgres creates nothing else in the database except its replication slots,
//! named `streamgres_slot_*` and `streamgres_snap_*`.
//!
//! # The API
//!
//! - [`Config`]: the database URL, and optionally the schemas, pool size, memory limit, default ttl and start timeout.
//! - [`Streamgres`]: [`start`](Streamgres::start), [`load_live`](Streamgres::load_live),
//!   [`status`](Streamgres::status) and [`shutdown`](Streamgres::shutdown).
//! - [`LoadLive`]: one read, with [`ttl`](LoadLive::ttl) and [`with_trace`](LoadLive::with_trace).
//! - [`Rows`], [`Row`] and [`Column`]: the answer, each cell in Postgres's binary format.
//! - [`Trace`] and [`Status`]: who answered a read, and the engine's health.
//!
//! # Feature flags
//!
//! - `diesel`: `load_live` on Diesel queries, in the `diesel` module. Pins Diesel to `=2.3.14`.
//! - `server`: the WebSocket sync server and its binaries.
//!
//! The other public modules are the engine's internals, used by the server, the benches and the tests. They are
//! hidden from these docs and are not part of the supported API.

mod cache;
#[allow(deprecated)]
pub use cache::LoadAndSync;
pub use cache::{
    Column, Config, Error, LoadLive, Op, Param, Row, Rows, Served, SessionError, Sql, Status,
    Streamgres, Trace, Ttl, WithTrace,
};
#[cfg(feature = "diesel")]
pub mod diesel;
#[cfg(feature = "server")]
#[doc(hidden)]
pub mod client;
mod compose;
#[doc(hidden)]
pub mod ivm;
#[doc(hidden)]
pub mod log;
#[doc(hidden)]
pub mod metric;
#[doc(hidden)]
pub mod model;
#[cfg(feature = "server")]
#[doc(hidden)]
pub mod otel;
#[doc(hidden)]
pub mod parser;
#[cfg(feature = "server")]
#[doc(hidden)]
pub mod profile;
#[doc(hidden)]
pub mod shutdown;
#[doc(hidden)]
pub mod stats;
#[doc(hidden)]
pub mod sync;
