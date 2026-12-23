//! A handler Streamgres runs on a subscription's events, one at a time and in order, until it stops, is stopped or Streamgres shuts down.

use std::collections::VecDeque;
use std::fmt::Display;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::Changes;
use super::event::Event;
use super::status::{SubscriptionState, SubscriptionStatus};
use crate::cache::api::deadline;
use crate::cache::{Error, Op};

/// The most stopped or failed listeners `status()` remembers, the oldest forgotten first.
const ENDED_MAX: usize = 64;

/// What a handler asks for after an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Stop,
}

/// A running handler; dropping it leaves the handler running, so stop it with [`Listener::stop`] or by returning [`Flow::Stop`].
#[derive(Clone)]
pub struct Listener {
    shared: Arc<Shared>,
}

/// What a listener's task, its handle and shutdown share.
struct Shared {
    name: Arc<str>,
    stop: watch::Sender<bool>,
    /// How the listener ended, `None` while it runs.
    done: watch::Sender<Option<Result<(), Error>>>,
    abort: Mutex<Option<tokio::task::AbortHandle>>,
}

impl Listener {
    /// The label given with `name()`, or the call site.
    pub fn name(&self) -> &str {
        &self.shared.name
    }

    /// Asks the handler to stop after the event it is on, without waiting; [`Listener::stopped`] waits.
    pub fn stop(&self) {
        self.shared.stop.send_replace(true);
    }

    /// Whether the handler has ended.
    pub fn is_stopped(&self) -> bool {
        self.shared.done.borrow().is_some()
    }

    /// Waits for the handler to end: `Ok` when it stopped or Streamgres shut down, the error when its stream failed or it panicked; never call it from the handler itself.
    pub fn stopped(&self) -> Op<'_, Result<(), Error>> {
        Op::new(async move {
            let mut done = self.shared.done.subscribe();
            match done.wait_for(Option::is_some).await {
                Ok(outcome) => outcome.clone().unwrap_or(Ok(())),
                // The runtime went away with the task, which has then ended.
                Err(_) => Ok(()),
            }
        })
    }
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Listener")
            .field("name", &self.shared.name)
            .field("stopped", &self.is_stopped())
            .finish()
    }
}

/// Every listener of one Streamgres: the running ones, to stop at shutdown, and the last ones that ended, for `status()`.
#[derive(Default)]
pub(crate) struct Listeners {
    running: Mutex<Vec<Arc<Shared>>>,
    ended: Mutex<VecDeque<SubscriptionStatus>>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Listeners {
    /// The last listeners that stopped or failed, oldest first.
    pub(crate) fn ended(&self) -> Vec<SubscriptionStatus> {
        locked(&self.ended).iter().cloned().collect()
    }

    /// Stops every listener: each finishes the event it is on within `wait`, and is aborted after.
    pub(crate) async fn stop_all(&self, wait: Duration) {
        let running: Vec<Arc<Shared>> = locked(&self.running).clone();
        for listener in &running {
            listener.stop.send_replace(true);
        }
        let deadline = deadline(wait);
        for listener in &running {
            let mut done = listener.done.subscribe();
            let ended = tokio::time::timeout_at(deadline, done.wait_for(Option::is_some)).await;
            if ended.is_err()
                && let Some(abort) = locked(&listener.abort).as_ref()
            {
                abort.abort();
            }
        }
    }

    /// Moves a listener that ended from the running ones to the ended ones.
    fn finished(&self, shared: &Arc<Shared>, status: SubscriptionStatus) {
        locked(&self.running).retain(|running| !Arc::ptr_eq(running, shared));
        let mut ended = locked(&self.ended);
        ended.push_back(status);
        while ended.len() > ENDED_MAX {
            ended.pop_front();
        }
        assert!(ended.len() <= ENDED_MAX);
    }
}

/// Runs `handler` on every event of `changes` on `runtime`, until it returns [`Flow::Stop`], is stopped, its stream ends, or it panics.
pub(crate) fn spawn<R, H, F, E>(
    runtime: &tokio::runtime::Handle,
    listeners: &Arc<Listeners>,
    changes: Changes<R>,
    handler: H,
) -> Listener
where
    R: Send + 'static,
    H: FnMut(Event<R>) -> F + Send + 'static,
    F: Future<Output = Result<Flow, E>> + Send + 'static,
    E: Display + Send + 'static,
{
    let subscriber = changes.subscriber().clone();
    subscriber.run_by_listener();
    let shared = Arc::new(Shared {
        name: subscriber.label(),
        stop: watch::Sender::new(false),
        done: watch::Sender::new(None),
        abort: Mutex::new(None),
    });
    let task = runtime.spawn(run(changes, handler, shared.stop.subscribe()));
    // The abort handle is set before shutdown can see the listener, so a stuck one can always be aborted.
    *locked(&shared.abort) = Some(task.abort_handle());
    locked(&listeners.running).push(shared.clone());
    let (listeners, finished) = (listeners.clone(), shared.clone());
    runtime.spawn(async move {
        let outcome = match task.await {
            Ok(outcome) => outcome,
            Err(error) if error.is_panic() => {
                let panic = error.into_panic();
                let text = super::super::engine::panic_text(&*panic).to_owned();
                log::error!("the listener {} panicked: {text}", finished.name);
                Err(Error::Panicked(text))
            }
            Err(_) => Err(Error::Stopped(
                "the handler did not finish within the shutdown wait".into(),
            )),
        };
        let state = match &outcome {
            Ok(()) => SubscriptionState::Stopped,
            Err(error) => SubscriptionState::Failed(error.to_string()),
        };
        listeners.finished(&finished, subscriber.status(state));
        finished.done.send_replace(Some(outcome));
    });
    Listener { shared }
}

/// The listener's loop: one event at a time, the handler's time and errors counted on its subscription.
async fn run<R, H, F, E>(
    mut changes: Changes<R>,
    mut handler: H,
    mut stop: watch::Receiver<bool>,
) -> Result<(), Error>
where
    H: FnMut(Event<R>) -> F,
    F: Future<Output = Result<Flow, E>>,
    E: Display,
{
    loop {
        let next = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return Ok(()),
            next = changes.next() => next,
        };
        let event = match next {
            None => return Ok(()),
            Some(Err(error)) => return Err(error),
            Some(Ok(event)) => event,
        };
        let started = Instant::now();
        let flow = handler(event).await;
        changes
            .subscriber()
            .handled(started.elapsed(), flow.is_err());
        match flow {
            Ok(Flow::Continue) => {}
            Ok(Flow::Stop) => return Ok(()),
            // An error is the handler's to retry; holding later events back for it would stall them all.
            Err(error) => log::warn!(
                "the listener {} failed on an event: {error}",
                changes.subscriber().label()
            ),
        }
    }
}
