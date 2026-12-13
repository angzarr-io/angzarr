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
