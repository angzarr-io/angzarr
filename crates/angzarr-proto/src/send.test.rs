//! The bounds off `wasm32`: [`MaybeSend`] is `Send`, [`MaybeSync`] is
//! `Sync`, and a [`BoxFuture`] is `Send`; and the [`Spawn`] seam they bound.
//!
//! Why: on a native target a server moves what these bound (a store's
//! futures, a component's dispatch) onto a multi-threaded runtime's other
//! threads. Were a bound to lose its `Send` or `Sync` there, code generic
//! over it could no longer hand its value to another thread. Each test
//! compiling is half the proof; running it on another thread is the other.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::thread;

use super::{BoxFuture, MaybeSend, MaybeSync, Spawn};

/// Shares `value` with another thread and reads it there: compiles only if
/// `MaybeSend + MaybeSync` is `Send + Sync`.
fn read_on_another_thread<T: MaybeSend + MaybeSync + Copy + 'static>(value: Arc<T>) -> T {
    thread::spawn(move || *value)
        .join()
        .expect("the other thread ran")
}

#[test]
fn a_maybe_send_and_sync_value_is_shared_with_another_thread_off_wasm() {
    assert_eq!(read_on_another_thread(Arc::new(7_u8)), 7);
}

#[test]
fn a_boxed_future_is_polled_on_another_thread_off_wasm() {
    let mut future: BoxFuture<'static, u8> = Box::pin(async { 7 });
    let polled = thread::spawn(move || {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    })
    .join()
    .expect("the other thread ran");
    assert_eq!(polled, Poll::Ready(7));
}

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
/// thread starts them (a supervisor, a child's output copy, an event handler),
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
    thread::spawn(move || {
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
