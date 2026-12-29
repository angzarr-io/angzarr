//! [`TokioSpawn`]: the host's [`Spawn`] on its tokio runtime, beside
//! [`TokioTime`](crate::TokioTime), its time; and how this crate awaits
//! the end of a task it handed the host (`spawned`).
//!
//! Every task this crate runs (a child's supervisor, the copy of a child's
//! output, the App's event handlers, the read of a config's file) is handed to the
//! [`Spawn`] the host gives it, never to `tokio::spawn`: the host decides
//! where its tasks run, and can count them. Those tasks use tokio's
//! process, timer and socket drivers, so the spawner runs them within a
//! tokio runtime, as [`TokioSpawn`] does.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::task::{Context, Poll};

use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::Spawn;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tonic::codegen::Service;
use tonic::server::NamedService;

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

/// `work` awaited, each poll of it, when business code `may_block`, on a
/// multi-threaded runtime's worker made with the worker's other tasks
/// handed on (`tokio::task::block_in_place`). The kernel runs business
/// code (an aggregate's decide, a policy) synchronously as it is polled,
/// and business code may block; a task the worker held next (in its slot
/// that no other worker takes) would wait out the block, so commands for
/// other streams, which share nothing, would not run at once. On a
/// current-thread runtime, which has no other worker to hand on to, or
/// when business code never blocks, it is polled as is.
pub(crate) async fn off_worker<F: Future>(may_block: bool, work: F) -> F::Output {
    let threaded = may_block
        && tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(|cx| match threaded {
        true => tokio::task::block_in_place(|| work.as_mut().poll(cx)),
        false => work.as_mut().poll(cx),
    })
    .await
}

/// A gRPC service of a program's own whose calls may block the thread that they are
/// polled on ([`off_worker`]): the program's server answers its other calls meanwhile,
/// its health checks among them, on one processor too. Not on a current-thread runtime.
#[derive(Clone, Debug)]
pub struct MayBlock<S>(pub S);

impl<S, Request> Service<Request> for MayBlock<S>
where
    S: Service<Request>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: Request) -> Self::Future {
        Box::pin(off_worker(true, self.0.call(request)))
    }
}

impl<S: NamedService> NamedService for MayBlock<S> {
    const NAME: &'static str = S::NAME;
}

/// The host's spawner, for tasks whose steps may block the thread they are
/// polled on ([`off_worker`]): an event handler's.
pub(crate) struct OffWorker {
    pub(crate) spawn: std::sync::Arc<dyn Spawn>,
    pub(crate) may_block: bool,
}

impl Spawn for OffWorker {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        let work = off_worker(self.may_block, task);
        self.spawn.spawn(Box::pin(work));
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
    /// the host's executor dropped it first (its runtime shutting down). Asked
    /// once it has ended, never again.
    pub(crate) async fn ended(&mut self) -> Option<T> {
        match (&mut self.0).await {
            Ok(Ok(output)) => Some(output),
            Ok(Err(panic)) => std::panic::resume_unwind(panic),
            Err(_) => None,
        }
    }
}

#[cfg(test)]
#[path = "spawn.test.rs"]
mod tests;
