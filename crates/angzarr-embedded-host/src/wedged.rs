//! The App's watch of its writes against the wedge bound (decision 14.164;
//! angzarr-project's `health.md` §4: WRITER_WEDGED and STORE_LOCKED):
//! every write the App's calls make is made with its [`WriteWatch`] as the
//! store's write lock hook, the watch told its outcome
//! ([`Observed::watched`](angzarr_embedded::Observed::watched)), and the
//! watch ticks once every bound, `wedged_write_factor` times the store's
//! lock wait ([`AppBuilder::wedged_write_factor`](crate::AppBuilder::wedged_write_factor)),
//! on the host's timer, on one task handed to the host's spawner from
//! [`AppBuilder::start`](crate::AppBuilder::start) to
//! [`App::shutdown`](crate::App::shutdown). A store with no write lock of
//! this process's ([`EventStore::lock_wait`](angzarr_embedded::EventStore::lock_wait)
//! `None`) is not watched: nothing of it can wedge.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{self, StopHandle};
use angzarr_embedded::{Spawn, Wait, WriteWatch};

use crate::spawn::{spawned, Joined};

/// The watch ticking on its task: stopped at shutdown, or when dropped.
pub(crate) struct Watching {
    stop: StopHandle,
    task: Option<Joined<()>>,
}

/// `watch` ticking every `bound` on `wait`, the host's timer, on a task
/// handed to `spawn`, the host's spawner.
pub(crate) fn start(
    watch: Arc<WriteWatch>,
    wait: Arc<dyn Wait>,
    bound: Duration,
    spawn: &dyn Spawn,
) -> Watching {
    let (stop, stopped) = angzarr_bus::stop();
    let task = spawned(spawn, async move {
        watch.watch(&*wait, bound, stopped.fired()).await;
    });
    Watching {
        stop,
        task: Some(task),
    }
}

impl Watching {
    /// Told to stop, and its task awaited.
    pub(crate) async fn stopped(mut self) {
        self.stop.fire();
        if let Some(task) = self.task.take() {
            let _ = task.ended().await;
        }
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        self.stop.fire();
    }
}
