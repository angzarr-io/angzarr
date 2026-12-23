//! One open store as the application runs over it ([`Open`]): the store,
//! observed, the kernel its calls and its handlers' steps run through, its
//! wedge watch and the tasks that run beside it. It stands on no
//! [`App`](crate::App), so what it does for one store is built and tested
//! over that store alone; an App holds one per key ([`Slot`]).

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::{
    Backoff, CommitNotify, EventHandlers, Kernel, Observed, OnTasks, Outbox, Pending, Settings,
    Spawn, Store, WriteWatches,
};
use tokio::sync::OnceCell;

use crate::spawn::OffWorker;
use crate::wedged::{self, Watching};

/// What every store of an application is opened with: its settings, its
/// conditions, and what runs beside an open store.
pub(crate) struct Opening {
    pub(crate) settings: Arc<Settings>,
    /// The runtime's own conditions, which every open store's outcomes set
    /// and clear.
    pub(crate) conditions: RuntimeConditions,
    /// The runtime's watches of its stores' writes ([`crate::wedged`]).
    pub(crate) watches: Arc<WriteWatches>,
    /// The wedge bound's multiple of each store's lock wait.
    pub(crate) wedged_write_factor: u32,
    /// The backoff a store whose medium refused a write is tested on, and a
    /// handler's held stream tried again on.
    pub(crate) backoff: Backoff,
    /// The host's spawner: what runs beside a store runs on it.
    pub(crate) spawn: Arc<dyn Spawn>,
    /// The host's report callback.
    pub(crate) report: crate::report::OnReport,
    /// Whether a handler's step may block the thread it is polled on
    /// ([`crate::app`]).
    pub(crate) may_block: bool,
}

/// One store by its key: its kernel, from the first call that names it, and
/// the store itself, opened once.
pub(crate) struct Slot<S> {
    pub(crate) kernel: Kernel,
    pub(crate) open: OnceCell<Arc<Open<S>>>,
}

/// One open store. See the module.
pub(crate) struct Open<S> {
    /// Its kernel, holding what the runtime remembers of its handlers'
    /// failures (decision 14.165) and its view of the state cache.
    pub(crate) kernel: Kernel,
    /// Every write and read made on it sets and clears the runtime's
    /// conditions ([`Observed`]).
    pub(crate) store: Arc<Observed<S>>,
    /// Its event handlers, fed by its commits.
    pub(crate) handlers: EventHandlers,
    /// The watch's ticking, while the store has a write lock of this
    /// process's.
    ticking: Option<Watching>,
    /// The tests of its medium while it refuses writes.
    recovering: Watching,
}

impl Opening {
    /// `store`, named `name`, open: watched (decision 14.164; the owner's
    /// ruling of 2026-12-16) and its kernel `kernel`. Begun with it, on the
    /// host's spawner and time, until [`Open::stopped`]:
    ///
    /// - its watch, ticking every `wedged_write_factor` of its lock waits; a
    ///   store with no write lock of this process's
    ///   ([`EventStore::lock_wait`](angzarr_embedded::EventStore::lock_wait)
    ///   `None`) never ticks: nothing of it can wedge;
    /// - the tests of its medium while it refuses writes
    ///   ([`wedged::recovering`]).
    ///
    /// And the resend of owed outputs, told by the kernel's memory
    /// ([`crate::owed`]).
    pub(crate) fn open<S>(&self, name: &str, kernel: Kernel, store: S) -> Open<S>
    where
        S: Store + Outbox + CommitNotify + Send + Sync + 'static,
    {
        let time = || Arc::clone(self.settings.time());
        let watch = self.watches.watch_of(name);
        let ticking = store.lock_wait().map(|lock_wait| {
            let bound = angzarr_embedded::wedge_bound(lock_wait, self.wedged_write_factor);
            wedged::start(Arc::clone(&watch), time(), bound, &*self.spawn)
        });
        let observed = Observed::new(store, self.conditions.clone()).watched(watch);
        let store = Arc::new(observed);
        let recovering = wedged::recovering(Arc::clone(&store), time(), self.backoff, &*self.spawn);
        crate::owed::resend_on(self, name, &kernel, &store);
        let spawn = OffWorker {
            spawn: Arc::clone(&self.spawn),
            may_block: self.may_block,
        };
        let on = OnTasks {
            spawn: &spawn,
            retry: self.backoff,
            conditions: &self.conditions,
            told: crate::report::telling(&self.report, self.settings.measured_by()),
        };
        let handlers = EventHandlers::start(&kernel, &store, &on);
        Open {
            kernel,
            store,
            handlers,
            ticking,
            recovering,
        }
    }
}

impl<S> Open<S> {
    /// What runs beside it stopped, each awaited: its handlers first, handed
    /// what is pending for no longer than `within`, and what they still owe
    /// marked and answered.
    pub(crate) async fn stopped(self, within: Duration) -> Vec<Pending> {
        let pending = self.handlers.shutdown(within).await;
        for watching in self.ticking.into_iter().chain([self.recovering]) {
            watching.stopped().await;
        }
        pending
    }
}

#[cfg(test)]
#[path = "open.test.rs"]
mod tests;
