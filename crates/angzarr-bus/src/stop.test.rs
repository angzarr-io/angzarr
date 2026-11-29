//! The stop signal: fired once by any handle, seen by every clone of its
//! stop, woken without a runtime.

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use super::*;

/// A waker that counts its wakes.
#[derive(Default)]
struct Counting(AtomicUsize);

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn counted() -> (Arc<Counting>, Waker) {
    let counting = Arc::new(Counting::default());
    let waker = Waker::from(counting.clone());
    (counting, waker)
}

#[test]
fn test_a_new_stop_has_not_fired() {
    let (_handle, stop) = stop();
    assert!(!stop.is_fired());
}

#[test]
fn test_firing_the_handle_fires_the_stop_and_every_clone_of_it() {
    let (handle, stop) = stop();
    let clone = stop.clone();
    handle.fire();
    assert!(stop.is_fired());
    assert!(clone.is_fired());
}

#[test]
fn test_a_cloned_handle_fires_the_same_stop() {
    let (handle, stop) = stop();
    handle.clone().fire();
    assert!(stop.is_fired());
}

#[test]
fn test_firing_twice_is_the_same_as_once() {
    let (handle, stop) = stop();
    handle.fire();
    handle.fire();
    assert!(stop.is_fired());
}

#[test]
fn test_waiting_on_a_fired_stop_is_ready_at_once() {
    let (handle, stop) = stop();
    handle.fire();
    let (_, waker) = counted();
    let mut cx = Context::from_waker(&waker);
    assert_eq!(pin!(stop.fired()).poll(&mut cx), Poll::Ready(()));
}

#[test]
fn test_waiting_on_a_stop_that_has_not_fired_is_pending_until_it_does() {
    let (handle, stop) = stop();
    let (woken, waker) = counted();
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(stop.fired());
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(woken.0.load(Ordering::SeqCst), 0);
    handle.fire();
    assert_eq!(woken.0.load(Ordering::SeqCst), 1, "its task is woken");
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
}

#[test]
fn test_every_task_waiting_is_woken_by_one_fire() {
    let (handle, stop) = stop();
    let (first, first_waker) = counted();
    let (second, second_waker) = counted();
    let (a, b) = (stop.clone(), stop);
    let mut wait_a = pin!(a.fired());
    let mut wait_b = pin!(b.fired());
    assert_eq!(
        wait_a.as_mut().poll(&mut Context::from_waker(&first_waker)),
        Poll::Pending
    );
    assert_eq!(
        wait_b
            .as_mut()
            .poll(&mut Context::from_waker(&second_waker)),
        Poll::Pending
    );
    handle.fire();
    assert_eq!(first.0.load(Ordering::SeqCst), 1);
    assert_eq!(second.0.load(Ordering::SeqCst), 1);
}

#[test]
fn test_a_wait_dropped_before_the_fire_is_not_woken() {
    let (handle, stop) = stop();
    let (woken, waker) = counted();
    {
        let mut wait = pin!(stop.fired());
        let mut cx = Context::from_waker(&waker);
        assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending);
    }
    handle.fire();
    assert_eq!(woken.0.load(Ordering::SeqCst), 0);
}

#[test]
fn test_a_wait_polled_again_with_another_waker_wakes_the_latest() {
    let (handle, stop) = stop();
    let (old, old_waker) = counted();
    let (new, new_waker) = counted();
    let mut wait = pin!(stop.fired());
    let _ = wait.as_mut().poll(&mut Context::from_waker(&old_waker));
    let _ = wait.as_mut().poll(&mut Context::from_waker(&new_waker));
    handle.fire();
    assert_eq!(old.0.load(Ordering::SeqCst), 0);
    assert_eq!(new.0.load(Ordering::SeqCst), 1);
}
