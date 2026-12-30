//! One open store as the application runs over it ([`Open`]): the store,
//! observed, the kernel its calls and its handlers' steps run through, its
//! wedge watch and the tasks that run beside it. It stands on no
//! [`App`](crate::App), so what it does for one store is built and tested
//! over that store alone; an App holds one per key ([`Slot`]).

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::{
    Backoff, CommitNotify, DeadLetterStore, Delete, EventHandlers, Kernel, Observed, OnTasks,
    Settings, Spawn, Store, WriteWatches,
};
use tokio::sync::Mutex;

use crate::by_age::{News, PutBackAfter};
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
    /// Held by the one call that opens the store.
    pub(crate) opening: Mutex<()>,
    pub(crate) open: OnceLock<Arc<Open<S>>>,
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
    /// Its dead letters put back by their age, where the host set one.
    by_age: Option<ByAge>,
    /// Until it is stopped: the watch's ticking, while the store has a write lock
    /// of this process's; and the tests of its medium while it refuses writes.
    beside: Mutex<Vec<Watching>>,
}

/// The task that puts dead letters back by their age ([`crate::by_age`]), and what
/// it is told.
struct ByAge {
    putting: Mutex<Watching>,
    news: Arc<News>,
}

impl Opening {
    /// `store`, named `name`, open: watched (decision 14.164; the owner's
    /// ruling) and its kernel `kernel`. Begun with it, on the
    /// host's spawner and time, until [`Open::stopped`]:
    ///
    /// - its watch, ticking every `wedged_write_factor` of its lock waits; a
    ///   store with no write lock of this process's
    ///   ([`EventStore::lock_wait`](angzarr_embedded::EventStore::lock_wait)
    ///   `None`) never ticks: nothing of it can wedge;
    /// - the tests of its medium while it refuses writes
    ///   ([`wedged::recovering`]);
    /// - where the host set an age, `put_back_after`, its dead letters put back by
    ///   it ([`crate::by_age`]).
    pub(crate) fn open<S>(
        &self,
        name: &str,
        (kernel, store): (Kernel, S),
        put_back_after: Option<&PutBackAfter<S>>,
    ) -> Open<S>
    where
        S: Store
            + Delete
            + DeadLetterStore
            + angzarr_embedded::angzarr_ports::buffer::Buffer
            + CommitNotify
            + Send
            + Sync
            + 'static,
    {
        let time = || Arc::clone(self.settings.time());
        let watch = self.watches.watch_of(name);
        let ticking = store.lock_wait().map(|lock_wait| {
            let bound = angzarr_embedded::wedge_bound(lock_wait, self.wedged_write_factor);
            wedged::start(Arc::clone(&watch), time(), bound, &*self.spawn)
        });
        let observed = Observed::new(store, self.conditions.clone())
            .watched(watch)
            .measured(Arc::clone(self.settings.measured_by()), time());
        let store = Arc::new(observed);
        let recovering = wedged::recovering(Arc::clone(&store), time(), self.backoff, &*self.spawn);
        let spawn = OffWorker {
            spawn: Arc::clone(&self.spawn),
            may_block: self.may_block,
        };
        let told = crate::report::telling(&self.report, name);
        let news = put_back_after.map(|_| Arc::<News>::default());
        let on = OnTasks {
            spawn: &spawn,
            retry: self.backoff,
            conditions: &self.conditions,
            told: match &news {
                Some(news) => news.hearing(told),
                None => told,
            },
        };
        let handlers = EventHandlers::start(&kernel, &store, &on);
        let by_age = put_back_after.zip(news).map(|(after, news)| {
            let of = (kernel.clone(), Arc::clone(&store));
            let putting = Watching::begun(&*self.spawn, |stopped| {
                after.looks_after(of, (time(), self.backoff), Arc::clone(&news), stopped)
            });
            ByAge {
                putting: Mutex::new(putting),
                news,
            }
        });
        Open {
            kernel,
            store,
            handlers,
            by_age,
            beside: Mutex::new(ticking.into_iter().chain([recovering]).collect()),
        }
    }
}

impl<S> Open<S> {
    /// A handler of it was resumed: its dead letters may be put back again.
    pub(crate) fn resumed(&self) {
        if let Some(by_age) = &self.by_age {
            by_age.news.resumed();
        }
    }

    /// What runs beside it stopped, each awaited: first the putting back of dead
    /// letters, so that none is begun any more, then its handlers, handed
    /// what is pending for no longer than `within`. Dropped before its end, it is
    /// finished by the next.
    pub(crate) async fn stopped(&self, within: Duration) {
        if let Some(by_age) = &self.by_age {
            by_age.putting.lock().await.stopped().await;
        }
        self.handlers.shutdown(within).await;
        let mut beside = self.beside.lock().await;
        while let Some(watching) = beside.last_mut() {
            watching.stopped().await;
            beside.pop();
        }
    }
}
