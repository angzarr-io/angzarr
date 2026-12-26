//! The App's watches of its writes against the wedge bound (decision
//! 14.164; angzarr-project's `health.md` §4: WRITER_WEDGED and
//! STORE_LOCKED): every store has its own [`WriteWatch`], named by
//! [`Stores::named`](crate::Stores::named) and begun the first time the
//! App opens the store, at start or lazily on a call (the owner's
//! ruling). Every write to it, the App's calls' and its handlers', is
//! made with that watch as the store's write lock hook, the watch told its
//! outcome ([`Observed::watched`](angzarr_embedded::Observed::watched)),
//! and the watch ticks once every bound, `wedged_write_factor` times the
//! store's lock wait ([`AppBuilder::wedged_write_factor`](crate::AppBuilder::wedged_write_factor)),
//! on the host's timer, on a task of its own handed to the host's spawner
//! until [`App::shutdown`](crate::App::shutdown). A store with no write
//! lock of this process's ([`EventStore::lock_wait`](angzarr_embedded::EventStore::lock_wait)
//! `None`) never ticks: nothing of it can wedge. WRITER_WEDGED's failure
//! names the wedged store ([`angzarr_embedded::WriterWedged`]).
//!
//! Beside it, on a task of its own for as long, the store's medium is
//! tested whenever it refuses writes ([`recovering`]; decision 14.200):
//! UNWRITABLE clears, and the handlers go on, with no call made to the App.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{self, Stop, StopHandle};
use angzarr_embedded::{Backoff, EventStore, Observed, Spawn, Time, WriteWatch};

use crate::spawn::{spawned, Joined};

/// A store's watch on a task of the host's: stopped at shutdown, or when
/// dropped.
pub(crate) struct Watching {
    stop: StopHandle,
    task: Option<Joined<()>>,
}

/// `watch` ticking every `bound` on `time`, the host's, on a task
/// handed to `spawn`, the host's spawner.
pub(crate) fn start(
    watch: Arc<WriteWatch>,
    time: Arc<dyn Time>,
    bound: Duration,
    spawn: &dyn Spawn,
) -> Watching {
    Watching::begun(spawn, |stopped| async move {
        watch.watch(&*time, bound, stopped.fired()).await;
    })
}

/// `store`'s medium tested whenever it refuses writes
/// ([`Observed::recover`]), each test after a wait of `backoff` on `time`,
/// the host's, on a task handed to `spawn`, the host's spawner.
pub(crate) fn recovering<S>(
    store: Arc<Observed<S>>,
    time: Arc<dyn Time>,
    backoff: Backoff,
    spawn: &dyn Spawn,
) -> Watching
where
    S: EventStore + Send + Sync + 'static,
{
    Watching::begun(spawn, |stopped| async move {
        store.recover(&*time, backoff, stopped.fired()).await;
    })
}

impl Watching {
    /// `work`, which ends once it is stopped, on a task handed to `spawn`, the
    /// host's spawner.
    pub(crate) fn begun<W>(spawn: &dyn Spawn, work: impl FnOnce(Stop) -> W) -> Watching
    where
        W: Future<Output = ()> + Send + 'static,
    {
        let (stop, stopped) = angzarr_bus::stop();
        let task = Some(spawned(spawn, work(stopped)));
        Watching { stop, task }
    }

    /// Told to stop, and its task awaited: by the next who asks, where one is
    /// dropped at it.
    pub(crate) async fn stopped(&mut self) {
        self.stop.fire();
        if let Some(task) = &mut self.task {
            let _ = task.ended().await;
        }
        self.task = None;
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        self.stop.fire();
    }
}
