//! The host's spawner, counted: how a test holds angzarr to "every task is
//! the host's" (CLAUDE.md: where a resource is the contract, a test counts
//! it). Each task handed to it is counted, then run on a tokio runtime.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::Spawn;
use tokio::runtime::Handle;

use crate::TokioSpawn;

/// A [`TokioSpawn`] that counts the tasks handed to it.
pub(crate) struct Counting {
    inner: TokioSpawn,
    spawned: AtomicUsize,
}

impl Counting {
    /// Counting each task, then spawning it on `runtime`.
    pub(crate) fn on(runtime: Handle) -> Arc<Counting> {
        Arc::new(Counting {
            inner: TokioSpawn::new(runtime),
            spawned: AtomicUsize::new(0),
        })
    }

    /// How many tasks were handed to it.
    pub(crate) fn spawned(&self) -> usize {
        self.spawned.load(Ordering::SeqCst)
    }
}

impl Spawn for Counting {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.spawned.fetch_add(1, Ordering::SeqCst);
        self.inner.spawn(task);
    }
}

/// The host's spawner on the runtime the test runs on, as a
/// `#[tokio::main]` host hands it in: uncounted.
pub(crate) fn current() -> Arc<dyn Spawn> {
    Arc::new(TokioSpawn::current())
}

/// The host's spawner, everything its tasks log recorded: what an event
/// handler says of itself, it says on a task of its own, never in the call
/// that committed its event.
pub(crate) struct Logging(pub(crate) angzarr_embedded::testing::Logged);

impl Spawn for Logging {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        TokioSpawn::current().spawn(Box::pin(self.0.during(task)));
    }
}

/// The host's spawner, counting the tasks that have not ended.
#[derive(Clone, Default)]
pub(crate) struct Living(pub(crate) Arc<AtomicUsize>);

/// One task, until it ends or is dropped.
struct Alive(Arc<AtomicUsize>);

impl Drop for Alive {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Spawn for Living {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        let alive = Alive(Arc::clone(&self.0));
        TokioSpawn::current().spawn(Box::pin(async move {
            let _alive = alive;
            task.await;
        }));
    }
}
