//! Scenario tests on in-memory storage, no Postgres: hand-written IVM and join scenarios,
//! random writes checked against a reference evaluator, and the sync service's event handling.

// A test or a benchmark reads top to bottom, so a long one is left whole.
#![allow(clippy::too_many_lines)]

mod compound_join;
mod gated_pages;
mod ivm;
mod multi_table;
mod service_events;
mod sync_interleaving;
