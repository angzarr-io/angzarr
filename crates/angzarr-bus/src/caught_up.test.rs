use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use super::CaughtUp;

/// A waker that remembers it was woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A name never marked is not caught up: a host must not report SERVING
/// for a subscription the hub has not caught up (or does not serve).
#[test]
fn a_name_never_marked_is_not_caught_up() {
    let caught = CaughtUp::new();
    assert!(!caught.is("projector"));
}

/// Marking one subscription says nothing of another: the signal is per
/// subscription, never the hub's as a whole.
#[test]
fn a_mark_is_its_subscriptions_alone() {
    let caught = CaughtUp::new();
    caught.mark("fast");
    assert!(caught.is("fast"));
    assert!(!caught.is("slow"), "another subscription is not marked");
}

/// A clone is the same signal: the host holds one while the hub, serving,
/// marks through its own.
#[test]
fn a_clone_sees_the_hubs_marks() {
    let caught = CaughtUp::new();
    let host = caught.clone();
    caught.mark("projector");
    assert!(host.is("projector"));
}

/// A serve that ends clears what it marked, and only that: a host must
/// report NOT_SERVING once nothing serves the subscription.
#[test]
fn a_clear_unmarks_the_names_given() {
    let caught = CaughtUp::new();
    caught.mark("a");
    caught.mark("b");
    caught.clear(["a"]);
    assert!(!caught.is("a"));
    assert!(caught.is("b"), "a name not cleared stays caught up");
}

/// A wait resolves at once for a subscription already caught up: a host
/// that starts watching late is not left waiting for a change that
/// happened before it looked.
#[test]
fn a_wait_on_a_caught_up_subscription_resolves_at_once() {
    let caught = CaughtUp::new();
    caught.mark("projector");
    let mut cx = Context::from_waker(Waker::noop());
    let mut wait = pin!(caught.wait("projector"));
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
}

/// A wait is woken by the mark, not found by polling: a host reports
/// SERVING when the catch-up ends, with no loop of its own. Another
/// subscription's mark wakes it but does not resolve it.
#[test]
fn a_wait_is_woken_by_its_subscriptions_mark_and_resolves_on_it_alone() {
    let caught = CaughtUp::new();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(caught.wait("slow"));
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending);
    caught.mark("fast");
    assert!(woken.0.swap(false, Ordering::SeqCst), "a change wakes it");
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending, "not its own");
    caught.mark("slow");
    assert!(woken.0.load(Ordering::SeqCst), "its mark wakes it");
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
}
