//! Watches: queries kept current for `on_change` subscribers, each sent the view once and then only what changed; the design is in docs/design.md under Watching a query.

mod event;
mod key;
mod merge;
mod registry;
mod view;

use std::sync::Arc;

pub use event::{Cause, Change, Event, OwnedRow, Position};
pub use key::Key;
pub(crate) use registry::{Registry, Subscriber, advance, subscribe};

use crate::cache::Error;
use registry::Taken;

/// One subscription to a query: the view as its first event, then one event per change, merged when it falls behind; dropping it ends the subscription.
pub struct Changes {
    subscriber: Arc<Subscriber>,
    done: bool,
}

impl Changes {
    pub(crate) fn new(subscriber: Arc<Subscriber>) -> Changes {
        Changes {
            subscriber,
            done: false,
        }
    }

    /// The next event, waiting for one; an error ends the subscription, and `None` means it has ended.
    pub async fn next(&mut self) -> Option<Result<Event, Error>> {
        while !self.done {
            match self.subscriber.take() {
                Taken::Event(event) => return Some(event.map_err(Error::Unavailable)),
                Taken::Ended(error) => {
                    self.done = true;
                    return error.map(Err);
                }
                Taken::Nothing => self.subscriber.wake.notified().await,
            }
        }
        None
    }
}

impl std::fmt::Debug for Changes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Changes").field("done", &self.done).finish()
    }
}
