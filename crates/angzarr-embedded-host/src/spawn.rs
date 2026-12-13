//! [`TokioSpawn`]: the host's [`Spawn`] on its tokio runtime, beside
//! [`TokioWait`](crate::TokioWait), its timer; and how this crate awaits
//! the end of a task it handed the host (`spawned`).
//!
//! Every task this crate runs (a child's supervisor, the copy of a child's
//! output, the App's bus, the read of a config's file) is handed to the
//! [`Spawn`] the host gives it, never to `tokio::spawn`: the host decides
//! where its tasks run, and can count them. Those tasks use tokio's
//! process, timer and socket drivers, so the spawner runs them within a
//! tokio runtime, as [`TokioSpawn`] does.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::task::Poll;

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::Spawn;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

/// Each task spawned on the tokio runtime the host hands in, by its
/// [`Handle`]: no runtime of its own, and none looked up later.
#[derive(Clone, Debug)]
pub struct TokioSpawn {
    runtime: Handle,
}

impl TokioSpawn {
    /// Spawns on `runtime`, the host's.
    pub fn new(runtime: Handle) -> TokioSpawn {
        TokioSpawn { runtime }
    }

    /// Spawns on the runtime it is called on (`Handle::current`): what a
    /// host's `#[tokio::main]` hands in. Panics outside a tokio runtime, as
    /// `Handle::current` does.
    pub fn current() -> TokioSpawn {
        TokioSpawn::new(Handle::current())
    }
}

impl Spawn for TokioSpawn {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        // Detached: the task runs to its end; its end is awaited, where it
        // is, through what it sends ([`spawned`]).
        drop(self.runtime.spawn(task));
    }
}

/// How a task handed to the host's spawner ended: its output, or the
/// panic that ended it.
type Ended<T> = std::thread::Result<T>;

/// `task` handed to `spawn`, its end awaited through the [`Joined`]: as
/// tokio's `JoinHandle` gives it, its output, its panic resumed in the
/// awaiter, or nothing when the host's executor dropped it before its end.
pub(crate) fn spawned<T: Send + 'static>(
    spawn: &dyn Spawn,
    task: impl Future<Output = T> + Send + 'static,
) -> Joined<T> {
    let (told, ended) = oneshot::channel();
    spawn.spawn(Box::pin(async move {
        let _ = told.send(caught(task).await);
    }));
    Joined(ended)
}

/// `task`, a panic in any poll of it caught: what ends it.
async fn caught<F: Future>(task: F) -> Ended<F::Output> {
    let mut task = std::pin::pin!(task);
    std::future::poll_fn(move |cx| {
        match std::panic::catch_unwind(AssertUnwindSafe(|| task.as_mut().poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(panic) => Poll::Ready(Err(panic)),
        }
    })
    .await
}

/// The end of a task handed to the host's spawner ([`spawned`]).
pub(crate) struct Joined<T>(oneshot::Receiver<Ended<T>>);

impl<T> Joined<T> {
    /// The task's output once it ends; its panic resumed here; `None` when
    /// the host's executor dropped it first (its runtime shutting down).
    pub(crate) async fn ended(self) -> Option<T> {
        match self.0.await {
            Ok(Ok(output)) => Some(output),
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            Err(_) => None,
        }
    }
}

#[cfg(test)]
#[path = "spawn.test.rs"]
mod tests;
