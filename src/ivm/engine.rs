//! The seam between an engine and its runtime: the engine records the reads it needs and the runtime lands them current, so positions never enter the engine.

use std::sync::Arc;

use super::Delta;
use crate::model::frame::SharedRow;
use crate::model::{DataFrameKey, DataFrameRow, SingleTableReadQuery, SubId, WriteQuery};

/// The engine's handle for one storage read, unique for its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FetchId(pub u64);

/// Why a read was asked for: a snapshot, a narrowed join value, a refill, a page's lookup, or one row whose only image is partial.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchKind {
    Snapshot,
    Narrowed,
    Refill,
    Lookup,
    Row,
}

/// One storage read an engine wants run, its query shared so the filter is never copied.
#[derive(Debug, Clone, PartialEq)]
pub struct Fetch {
    pub id: FetchId,
    pub sub: SubId,
    pub kind: FetchKind,
    pub query: Arc<SingleTableReadQuery>,
}

/// What an engine exposes to the runtime: subscribe, route, land reads, and hand over the reads it wants.
pub trait Engine {
    /// The subscription spec this engine registers.
    type Query;

    /// Registers a subscription, returning its id and whatever of its first rows is at hand.
    fn subscribe(&mut self, query: Self::Query) -> (SubId, Vec<Delta>);

    /// Remove a subscription; reads still in flight for it land as no-ops.
    fn unsubscribe(&mut self, sub: SubId);

    /// Removes every subscription waiting on a read that will never be served, naming them so their owners can be told.
    fn refuse(&mut self, fetch: &Fetch) -> Vec<SubId>;

    /// The subscriptions whose first rows may complete when `fetch` lands.
    fn waiting_on(&self, fetch: &Fetch) -> Vec<SubId>;

    /// The rows dropped since the last call, to be freed off this thread.
    fn take_dead(&mut self) -> Vec<SharedRow>;

    /// The subscriptions one of whose pages stopped reaching past rows its join gate rejects since the last call.
    fn take_capped(&mut self) -> Vec<SubId> {
        Vec::new()
    }

    /// Routes one write to every subscription it affects.
    fn route(&mut self, write: &WriteQuery) -> Vec<Delta>;

    /// Lands a read's rows, already brought up to date, adopting and tagging each, never adopting a partial row; `worst_read` sets a full read's frontier.
    fn land(
        &mut self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
        worst_read: Option<&DataFrameRow>,
    ) -> Vec<Delta>;

    /// Takes the reads recorded since the last call, in order.
    fn requests(&mut self) -> Vec<Fetch>;

    /// Whether every row of `sub`'s first result has arrived and, for a tree, every part is live.
    fn hydrated(&self, sub: SubId) -> bool;

    /// The engine's routing counters.
    #[cfg(feature = "internals")]
    fn stats(&self) -> &super::IvmStats;
}
