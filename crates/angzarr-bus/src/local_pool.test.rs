//! [`LocalPool`]: a deterministic single-thread executor for tests.
//!
//! Tasks spawned through its [`Spawn`] wait in a queue until the test runs
//! the pool ([`LocalPool::run_until_stalled`]); a run polls every woken task,
//! and every task spawned meanwhile, until none can make progress. Nothing
//! runs on another thread, and nothing runs between the test's own steps, so
//! a test puts a race's two halves in the order it means.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Wake, Waker};

use angzarr_ports::{BoxFuture, CommitSignal, Spawn};

/// `mutex` locked, whatever a panicked holder left: these tests panic on
/// purpose.
pub(crate) fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A deterministic single-thread executor: the host's [`Spawn`] in a test.
#[derive(Default)]
pub(crate) struct LocalPool {
    spawned: Arc<Spawned>,
    /// Every task spawned, by its number; none once it has ended.
    tasks: Vec<Option<Task>>,
}

/// The tasks spawned and not yet adopted by the pool.
#[derive(Default)]
struct Spawned(Mutex<Vec<BoxFuture<'static, ()>>>);

impl Spawn for Spawned {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        locked(&self.0).push(task);
    }
}

/// One task of the pool, and whether it was woken since it was last polled.
pub(crate) struct Task {
    future: BoxFuture<'static, ()>,
    woken: Arc<Woken>,
}

/// A task's waker: a flag the pool reads.
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl LocalPool {
    pub(crate) fn new() -> LocalPool {
        LocalPool::default()
    }

    /// The pool as the host's [`Spawn`]: what a component is started with.
    pub(crate) fn spawner(&self) -> Arc<dyn Spawn> {
        self.spawned.clone()
    }

    /// Run `future` on the pool; its output is kept in the [`Watched`].
    pub(crate) fn spawn_watched<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Watched<T> {
        let watched = Watched(Arc::new(Mutex::new(None)));
        let slot = watched.0.clone();
        self.spawned.spawn(Box::pin(async move {
            let out = future.await;
            *locked(&slot) = Some(out);
        }));
        watched
    }

    /// Poll every woken task, and every task spawned meanwhile, until none
    /// can make progress.
    pub(crate) fn run_until_stalled(&mut self) {
        while self.adopt() | self.poll_woken() {}
    }

    /// How many tasks have not ended.
    pub(crate) fn live(&self) -> usize {
        self.tasks.iter().flatten().count() + locked(&self.spawned.0).len()
    }

    /// Drop task `number` (from 0, as they were spawned) where it is, as a
    /// host's executor drops a task it aborts or a runtime it shuts down.
    pub(crate) fn abort(&mut self, number: usize) {
        self.adopt();
        self.tasks[number] = None;
    }

    /// Take task `number` out, which runs no further until it is [put
    /// back](Self::put_back): one that a busy executor has not come to yet.
    pub(crate) fn take_out(&mut self, number: usize) -> Option<Task> {
        self.adopt();
        self.tasks[number].take()
    }

    pub(crate) fn put_back(&mut self, number: usize, task: Option<Task>) {
        self.tasks[number] = task;
    }

    /// Take the tasks spawned since the last call, each woken; whether there
    /// were any.
    fn adopt(&mut self) -> bool {
        let spawned = std::mem::take(&mut *locked(&self.spawned.0));
        let any = !spawned.is_empty();
        self.tasks.extend(spawned.into_iter().map(|future| {
            Some(Task {
                future,
                woken: Arc::new(Woken(AtomicBool::new(true))),
            })
        }));
        any
    }

    /// Poll each woken task once, dropping those that end; whether any was
    /// polled.
    fn poll_woken(&mut self) -> bool {
        let mut polled = false;
        for slot in &mut self.tasks {
            let Some(task) = slot else { continue };
            if !task.woken.0.swap(false, Ordering::SeqCst) {
                continue;
            }
            polled = true;
            let waker = Waker::from(task.woken.clone());
            let mut cx = Context::from_waker(&waker);
            if task.future.as_mut().poll(&mut cx).is_ready() {
                *slot = None;
            }
        }
        polled
    }
}

/// A future's output, once the pool has run it to its end.
pub(crate) struct Watched<T>(Arc<Mutex<Option<T>>>);

impl<T> Watched<T> {
    /// The output, if the future has ended; taken once.
    pub(crate) fn take(&self) -> Option<T> {
        locked(&self.0).take()
    }
}

/// Why: a call to a component hops between tasks, one task's progress waking
/// another. The pool runs nothing until the test runs it, then runs every
/// woken task, and every task spawned meanwhile, until none can progress;
/// what still waits stays live. The component's tests stand on that.
#[test]
fn local_pool_runs_tasks_woken_by_one_another_until_stalled() {
    let mut pool = LocalPool::new();
    let signal = CommitSignal::new();
    let raised = signal.wait();
    let spawner = pool.spawner();
    let woken = pool.spawn_watched(async move {
        spawner.spawn(Box::pin(async move { signal.notify() }));
        raised.await;
        "woken"
    });
    let stuck = pool.spawn_watched(std::future::pending::<()>());
    assert!(woken.take().is_none(), "nothing runs until the pool runs");

    pool.run_until_stalled();

    assert_eq!(woken.take(), Some("woken"));
    assert!(stuck.take().is_none());
    assert_eq!(pool.live(), 1, "the pending task is still live");
}
