//! What each Watch and subscription is doing, for [`crate::Status`]: forgotten listeners, slow handlers and failed ones show here.

use std::time::Duration;

use super::event::Position;

/// One watched query and its subscriptions.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WatchStatus {
    pub sql: String,
    /// The commit its last view is exact at.
    pub position: Position,
    pub rows: usize,
    /// What its last view weighs, counted within `max_memory`.
    pub memory_bytes: usize,
    pub subscriptions: Vec<SubscriptionStatus>,
}

/// One consumer of a Watch.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SubscriptionStatus {
    /// The label given with `name()`, or the call site.
    pub name: String,
    pub kind: SubscriptionKind,
    pub state: SubscriptionState,
    /// The position of the last event taken.
    pub position: Position,
    /// Keys whose change waits to be taken.
    pub pending_changes: usize,
    /// Times the view changed in the pending changes; commits the engine applied together count once.
    pub pending_commits: u64,
    /// How long the oldest pending change has waited.
    pub oldest_pending: Option<Duration>,
    /// Events that covered more than one commit, because the consumer fell behind.
    pub merged_events: u64,
    /// Events a listener's handler returned `Err` for.
    pub errors: u64,
    /// Time a listener's handler spent on events.
    pub handler_time: Duration,
}

/// Whether the application owns the stream or Streamgres runs a handler on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscriptionKind {
    Stream,
    Listener,
}

/// Whether a subscription still takes events.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SubscriptionState {
    Running,
    Stopped,
    /// Ended by an error or a handler's panic, with its message.
    Failed(String),
}
