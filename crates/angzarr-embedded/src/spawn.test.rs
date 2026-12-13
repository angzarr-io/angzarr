//! The spawn seam off wasm32: what a server host's executor must be.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

use angzarr_ports::BoxFuture;

use super::Spawn;

/// A host's executor reduced to its queue: each task is held until the
/// test runs it.
#[derive(Default)]
struct Queue(Mutex<Vec<BoxFuture<'static, ()>>>);

impl Spawn for Queue {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(task);
    }
}

/// `value`, which compiles only when it can be shared between threads.
fn shared<T: Send + Sync + ?Sized>(value: &T) -> &T {
    value
}

/// Why: off wasm32 angzarr hands the host's spawner tasks from whichever
/// thread starts them (a supervisor, a child's output copy, a bus's serve),
/// and a multi-threaded executor runs a task on whichever worker is free.
/// So the spawner is shared across threads, and a task spawned on one
/// thread runs on another. A `Spawn` that asked less could not be shared
/// by an application that is itself `Send + Sync`, or would pin a task to
/// the thread that spawned it.
#[test]
fn off_wasm_the_hosts_spawner_is_shared_and_its_tasks_move_between_threads() {
    let queue = Arc::new(Queue::default());
    let spawner: Arc<dyn Spawn> = queue.clone();
    shared::<dyn Spawn>(&*spawner);
    let ran = Arc::new(AtomicBool::new(false));
    let marked = ran.clone();
    std::thread::spawn(move || {
        spawner.spawn(Box::pin(
            async move { marked.store(true, Ordering::SeqCst) },
        ));
    })
    .join()
    .expect("the spawning thread ends");

    let tasks = std::mem::take(&mut *queue.0.lock().unwrap_or_else(PoisonError::into_inner));
    assert_eq!(tasks.len(), 1, "one task handed to the host");
    assert!(
        !ran.load(Ordering::SeqCst),
        "nothing runs until the host runs it"
    );
    for mut task in tasks {
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(task.as_mut().poll(&mut cx), Poll::Ready(()));
    }
    assert!(
        ran.load(Ordering::SeqCst),
        "the task ran on the host's thread"
    );
}
