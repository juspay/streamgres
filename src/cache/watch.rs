//! Watches: queries kept current for `on_change` subscribers, each sent the view once and then only what changed; the design is in docs/design.md under Watching a query.

mod event;
mod key;
mod listener;
mod merge;
mod registry;
mod status;
mod view;

use std::fmt::Display;
use std::future::{Future, IntoFuture};
use std::panic::Location;
use std::pin::Pin;
use std::sync::Arc;

pub use event::{Cause, Change, Event, OwnedRow, Position};
pub use key::Key;
pub(crate) use listener::Listeners;
pub use listener::{Flow, Listener};
pub(crate) use registry::{Registry, Subscriber, advance, subscribe};
pub use status::{SubscriptionKind, SubscriptionState, SubscriptionStatus, WatchStatus};

use crate::cache::{Error, Op, Sql, Streamgres};
use crate::sync::pg::connections::Task;
use registry::Taken;

/// How a subscription reads each row of its events.
type Read<R> = Arc<dyn Fn(OwnedRow) -> Result<R, String> + Send + Sync>;

/// One subscription to a query: the view as its first event, then one event per change, merged when it falls behind; dropping it ends the subscription.
pub struct Changes<R = OwnedRow> {
    subscriber: Arc<Subscriber>,
    read: Read<R>,
    done: bool,
}

impl<R> Changes<R> {
    /// The next event, waiting for one; an error ends the subscription, and `None` means it has ended.
    #[expect(
        clippy::should_implement_trait,
        reason = "an async stream, not an iterator"
    )]
    pub fn next(&mut self) -> Op<'_, Option<Result<Event<R>, Error>>> {
        Op::new(async move {
            while !self.done {
                match self.subscriber.take() {
                    Taken::Event(Err(reason)) => {
                        self.finish();
                        return Some(Err(Error::Unavailable(reason)));
                    }
                    Taken::Event(Ok(event)) => return Some(self.read(event)),
                    Taken::Ended(error) => {
                        self.done = true;
                        return error.map(Err);
                    }
                    Taken::Nothing => self.subscriber.wake.notified().await,
                }
            }
            None
        })
    }

    /// The event with its rows read as `R`; a row that does not read ends the subscription, as its type no longer fits the query.
    fn read(&mut self, event: Event) -> Result<Event<R>, Error> {
        event.try_map(&*self.read).map_err(|reason| {
            self.finish();
            Error::SchemaChanged(format!(
                "a row no longer reads as the requested type: {reason}"
            ))
        })
    }

    /// Ends the stream after a failure, so its subscription stops collecting changes while the stream is still held.
    fn finish(&mut self) {
        self.done = true;
        self.subscriber.close();
    }

    pub(crate) fn subscriber(&self) -> &Arc<Subscriber> {
        &self.subscriber
    }
}

impl<R> std::fmt::Debug for Changes<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Changes").field("done", &self.done).finish()
    }
}

/// A subscription not made yet: await it for a [`Changes`] stream, or [`OnChange::spawn`] a handler on it.
#[must_use = "a subscription does nothing until it is awaited or spawned"]
pub struct OnChange<'a, R = OwnedRow> {
    lib: &'a Streamgres,
    sql: Pin<Box<dyn Future<Output = Result<Sql, Error>> + Send + 'a>>,
    read: Read<R>,
    name: Option<String>,
    at: &'static Location<'static>,
}

impl<'a> OnChange<'a, OwnedRow> {
    /// A subscription to `sql`, its rows in Postgres's binary format.
    pub(crate) fn raw(lib: &'a Streamgres, sql: Sql, at: &'static Location<'static>) -> Self {
        OnChange::new(lib, Box::pin(async move { Ok(sql) }), Arc::new(Ok), at)
    }
}

impl<'a, R> OnChange<'a, R> {
    pub(crate) fn new(
        lib: &'a Streamgres,
        sql: Pin<Box<dyn Future<Output = Result<Sql, Error>> + Send + 'a>>,
        read: Read<R>,
        at: &'static Location<'static>,
    ) -> Self {
        OnChange {
            lib,
            sql,
            read,
            name: None,
            at,
        }
    }

    /// A label for `status()` and logs; not unique and never looked up. The call site by default.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Subscribes, waiting up to `read_wait` for the rows to load.
    async fn subscribe(self) -> Result<Changes<R>, Error> {
        let label: Arc<str> = match self.name {
            Some(name) => name.into(),
            None => self.at.to_string().into(),
        };
        let sql = self.sql.await?;
        let lib = self.lib.clone();
        // The wait needs a timer, so it runs on Streamgres's runtime and the caller needs none.
        let subscribing = self
            .lib
            .runtime()
            .spawn(async move { lib.watch_subscriber(&sql, &label).await });
        let subscriber = Task::new(subscribing)
            .join()
            .await
            .map_err(|error| Error::Stopped(error.to_string()))??;
        Ok(Changes {
            subscriber,
            read: self.read,
            done: false,
        })
    }
}

impl<'a, R: Send + 'static> OnChange<'a, R> {
    /// Subscribes from synchronous code, on Streamgres's runtime.
    pub fn wait(self) -> Result<Changes<R>, Error> {
        super::api::block_on(self.subscribe())
    }

    /// Runs `handler` on each event on Streamgres's runtime, one at a time and in order; an `Err` is logged and counted, and the handler goes on with the next event.
    pub fn spawn<H, F, E>(self, handler: H) -> Op<'a, Result<Listener, Error>>
    where
        H: FnMut(Event<R>) -> F + Send + 'static,
        F: Future<Output = Result<Flow, E>> + Send + 'static,
        E: Display + Send + 'static,
    {
        Op::new(async move {
            let lib = self.lib;
            let changes = self.subscribe().await?;
            Ok(listener::spawn(
                lib.runtime(),
                lib.listeners(),
                changes,
                handler,
            ))
        })
    }
}

impl<'a, R: Send + 'static> IntoFuture for OnChange<'a, R> {
    type Output = Result<Changes<R>, Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.subscribe())
    }
}
