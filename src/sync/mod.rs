//! Runs an engine against a real source, reconciling its asynchronous reads with a write stream that never stops.

pub mod embed;
#[cfg(feature = "internals")]
mod local;
#[cfg(feature = "internals")]
mod memory;
pub mod pg;
pub mod plan;
mod runtime;
mod service;
mod storage;

#[cfg(feature = "internals")]
pub use crate::model::SubId;
#[cfg(feature = "internals")]
pub use crate::model::{Position, Fetched};
#[cfg(feature = "internals")]
pub use local::Local;
pub use runtime::Runtime;
#[cfg(feature = "internals")]
pub use runtime::{Step, SyncStats};
pub use service::{Command, Notice, Service, Transaction};
pub use storage::StorageError;
#[cfg(feature = "internals")]
pub use memory::MemoryStorage;
#[cfg(feature = "internals")]
pub use storage::Storage;
