//! The synchronous driver for storage that answers at once, landing every read before each call returns; tests and the benchmark use it.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use super::runtime::{Runtime, Step};
use super::storage::Storage;
use crate::ivm::{Delta, Engine};
use crate::model::frame::SharedRow;
use crate::model::{Position, SubId, WriteQuery};

/// A runtime over an engine and an immediately answering storage, where `clock` counts writes and positions every read exactly.
pub struct Local<E: Engine, S: Storage> {
    runtime: Runtime<E>,
    storage: Rc<S>,
    clock: u64,
}

impl<E: Engine, S: Storage> Local<E, S> {
    /// A driver owning `engine` and reading from `storage`.
    pub fn new(engine: E, storage: Rc<S>) -> Self {
        Local {
            runtime: Runtime::new(engine),
            storage,
            clock: 0,
        }
    }

    /// Registers a subscription and returns its id and its whole first snapshot.
    pub fn register_query(&mut self, query: E::Query) -> (SubId, Vec<Delta>) {
        let (sub, step) = self.runtime.register(query);
        (sub, self.settle(step))
    }

    /// Removes a subscription and returns the rows only it held, for the caller to free.
    pub fn unregister_query(&mut self, sub: SubId) -> Vec<SharedRow> {
        self.runtime.unregister(sub);
        self.runtime.take_dead()
    }

    /// Routes one write at the next tick of the clock and returns every change it led to, reads included.
    pub fn incremental_update(&mut self, write: &WriteQuery) -> Vec<Delta> {
        self.clock += 1;
        let step = self.runtime.write(write, Position(u128::from(self.clock)));
        self.moved();
        self.settle(step)
    }

    /// Runs the reads a direct engine call asked for and returns the changes they led to.
    pub fn pump(&mut self) -> Vec<Delta> {
        let step = self.runtime.pump();
        self.settle(step)
    }

    /// The engine, for inspection.
    pub fn engine(&self) -> &E {
        self.runtime.engine()
    }

    /// The engine, for direct maintenance calls followed by [`Local::pump`].
    pub fn engine_mut(&mut self) -> &mut E {
        self.runtime.engine_mut()
    }

    /// The runtime, for its counters.
    pub fn runtime(&self) -> &Runtime<E> {
        &self.runtime
    }

    /// The storage handle.
    pub fn storage(&self) -> &Rc<S> {
        &self.storage
    }

    /// The stream moved: tell the storage, and learn its floor.
    fn moved(&mut self) {
        self.storage.advance(self.runtime.position());
        self.runtime.set_floor(self.storage.floor());
    }

    /// Runs and lands every read a step handed out until none is left, collecting the changes in order.
    fn settle(&mut self, step: Step) -> Vec<Delta> {
        let mut updates = step.updates;
        let mut queue: VecDeque<_> = step.selects.into();
        while let Some(fetch) = queue.pop_front() {
            let snapshot = immediate(self.storage.select(&fetch.query))
                .expect("Local drives storage that answers at once; use Service for asynchronous storage")
                .expect("Local drives storage that cannot fail");
            let landed = self.runtime.fetched(fetch.id, snapshot);
            updates.extend(landed.updates);
            queue.extend(landed.selects);
        }
        updates
    }
}

/// The output of a future that is ready as soon as it is created, or `None` if it would wait.
fn immediate<F: Future>(future: F) -> Option<F::Output> {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut context) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}
