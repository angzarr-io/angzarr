//! The bounds off `wasm32`: [`MaybeSend`] is `Send`, [`MaybeSync`] is
//! `Sync`, and a [`BoxFuture`] is `Send`.
//!
//! Why: on a native target a server moves what these bound (a store's
//! futures, a component's dispatch) onto a multi-threaded runtime's other
//! threads. Were a bound to lose its `Send` or `Sync` there, code generic
//! over it could no longer hand its value to another thread. Each test
//! compiling is half the proof; running it on another thread is the other.

use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::thread;

use super::{BoxFuture, MaybeSend, MaybeSync};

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
