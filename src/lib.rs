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
//! // The first read waits for the query to load; every read comes from memory.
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
//!   [`on_change`](Streamgres::on_change), [`status`](Streamgres::status) and [`shutdown`](Streamgres::shutdown).
//! - [`OnChange`]: a watched query; await it for a [`Changes`] stream of [`Event`]s, each a list of
//!   [`Change`]s keyed by [`Key`] at a [`Position`], or [`spawn`](OnChange::spawn) a handler for a [`Listener`].
//! - [`LoadLive`]: one read, with [`ttl`](LoadLive::ttl) and [`with_trace`](LoadLive::with_trace).
//! - [`Rows`], [`Row`] and [`Column`]: the answer, each cell in Postgres's binary format.
//! - [`Trace`] and [`Status`]: who answered a read, and the engine's health.
//!
//! # Feature flags
//!
//! - `diesel`: `load_live` and `on_change` on Diesel queries, in the `diesel` module. Pins Diesel to `=2.3.14`.
//!
//! The other public modules are the engine's internals, used by the bench and the tests. They are
//! hidden from these docs and are not part of the supported API.

// Unit tests read top to bottom, so a long one is left whole.
#![cfg_attr(test, allow(clippy::too_many_lines))]

mod cache;
pub use cache::{
    Cause, Change, Changes, Column, Config, Error, Event, Flow, Key, Listener, LoadLive, OnChange,
    Op, OwnedRow, Param, Position, Row, Rows, Served, SessionError, Sql, Status, Streamgres,
    SubscriptionKind, SubscriptionState, SubscriptionStatus, Trace, Ttl, WatchStatus, WithTrace,
};
mod compose;
#[cfg(feature = "diesel")]
pub mod diesel;

// The engine's modules are private, so the compiler reports what the public API never reaches; the `internals` feature opens them to this crate's tests.
macro_rules! internal {
    ($($name:ident),*) => {$(
        #[cfg(feature = "internals")]
        #[doc(hidden)]
        pub mod $name;
        #[cfg(not(feature = "internals"))]
        mod $name;
    )*};
}
internal!(ivm, model, parser, shutdown, sync);
