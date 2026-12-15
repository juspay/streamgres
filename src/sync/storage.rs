//! The storage boundary: where rows the engine does not yet hold are read
//! from. Every read is asynchronous and reports, with its rows, the WAL
//! location its snapshot reflects every commit up to. A source is told how
//! far the write stream has been delivered ([`Storage::advance`]) and may
//! only answer reads from snapshots at or below that point, so a read is
//! never ahead of what the engine has applied; it also says the lowest
//! location a read may be positioned at from now on ([`Storage::floor`]),
//! which is how far back the runtime keeps delivered writes to bring a
//! read up. A source that mints snapshots ahead of time (see `pg`) flips to
//! a newer snapshot only once the stream has passed it.

use std::fmt;
use std::sync::Arc;

use crate::model::{Position, SingleTableReadQuery, Snapshot, WriteQuery};

/// A failed storage read; the runtime parks the read and hands it out
/// again once the stream moves, unless the read was refused (the message
/// begins with [`REFUSED`]): that read will never succeed, and the
/// subscriptions depending on it are told why instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageError(pub String);

/// The prefix of a refusal's message.
pub const REFUSED: &str = "refused: ";

impl StorageError {
    /// A read that will never succeed, with the reason a client can be told.
    pub fn refused(reason: impl Into<String>) -> Self {
        StorageError(format!("{REFUSED}{}", reason.into()))
    }

    /// The reason, when the read was refused rather than merely failed.
    pub fn refusal(&self) -> Option<&str> {
        self.0.strip_prefix(REFUSED)
    }
}

impl fmt::Display for StorageError {
    /// The message.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StorageError {}

/// Read-only access to the source of truth for row data.
///
/// The engine and its runtime are single-threaded by design, so the
/// returned futures need not be `Send`; a driver awaits them on the thread
/// that owns the engine.
#[allow(async_fn_in_trait)]
pub trait Storage {
    /// Rows of `query.table` whose full row image satisfies `query.filter`,
    /// read from **one consistent snapshot** of the source, as (identity,
    /// image) pairs, together with the position that snapshot reflects.
    /// That position must not exceed the last [`Storage::advance`]: the
    /// snapshot may be behind the stream (the runtime brings its rows up),
    /// never ahead of it. When `limit` is finite the result must honor
    /// `order_by` and `limit` (window maintenance depends on getting the
    /// *best* rows); an unlimited query may return rows in any order.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError>;

    /// [`Storage::select`] for a query already shared: a source that runs
    /// the read as a task of its own takes the handle instead of copying
    /// the query. The default reads through the handle.
    async fn select_shared(
        &self,
        query: Arc<SingleTableReadQuery>,
    ) -> Result<Snapshot, StorageError> {
        self.select(&query).await
    }



    /// The stream has been delivered (and applied by the engine) up to
    /// `feed`: a snapshot at or below it may now serve reads.
    fn advance(&self, feed: Position);

    /// The lowest location a read issued from now on can be positioned
    /// at; the runtime keeps every delivered write above it.
    fn floor(&self) -> Position;

    /// A write the stream delivered at `at`, before it is routed: a source
    /// mirroring tables in memory applies it. No-op by default.
    fn absorb(&self, write: &WriteQuery, at: Position) {
        let _ = (write, at);
    }

}
