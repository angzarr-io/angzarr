use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use angzarr_ports::LetterCount;
use angzarr_proto::v1::{ComponentKind, Cover, ReadinessCondition};

use super::CaughtUp;

/// A waker that remembers it was woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A name never marked is not current: a host must not report a
/// subscription the hub has not caught up (or does not serve) as current.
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
/// report a subscription nothing serves as behind.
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

/// A wait is woken by the mark, not found by polling: a host reports the
/// subscription current when the catch-up ends, with no loop of its own. Another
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

fn stream(n: u8) -> Cover {
    Cover {
        aggregate: format!("order-{n}"),
        ..Cover::default()
    }
}

fn conditions(caught: &CaughtUp, name: &str, letters: LetterCount) -> Vec<ReadinessCondition> {
    let readiness = caught.readiness(name, ComponentKind::Projector, letters, false);
    readiness.conditions().collect()
}

/// Why: a stream held at a failure makes its handler degraded (decision
/// 14.166), and a host is told which stream, so it tells stuck from busy;
/// once the position moves it is current again.
#[test]
fn a_held_stream_is_degraded_named_until_released() {
    let caught = CaughtUp::new();
    caught.mark("projector");
    caught.hold("projector", &stream(1));
    caught.hold("projector", &stream(1));
    assert!(!caught.is("projector"), "a held stream is not current");
    let none = LetterCount::default();
    let readiness = caught.readiness("projector", ComponentKind::Projector, none, false);
    assert_eq!(readiness.held_streams, [stream(1)], "named, once");
    assert_eq!(
        conditions(&caught, "projector", none),
        [ReadinessCondition::Degraded]
    );
    caught.release("projector", &stream(1));
    assert!(caught.is("projector"), "released, current again");
    assert_eq!(conditions(&caught, "projector", none), []);
}

/// Why: no condition says a subscription is caught up (decision 14.166):
/// one whose pass has not finished reports nothing for it, and the
/// letters given are reported DEGRADED whatever its pass.
#[test]
fn the_letters_given_are_reported_and_no_pass_is() {
    let caught = CaughtUp::new();
    let letters = LetterCount {
        unreplayed_letters: 1,
        undelivered_outputs: 0,
    };
    let none = LetterCount::default();
    assert_eq!(conditions(&caught, "projector", none), []);
    use ReadinessCondition::Degraded;
    assert_eq!(conditions(&caught, "projector", letters), [Degraded]);
    caught.mark("projector");
    assert_eq!(conditions(&caught, "projector", letters), [Degraded]);
}

/// Why: a host watching readiness is woken by each change of standing, a
/// held stream and its release included, not only by a finished pass.
#[test]
fn a_hold_and_a_release_wake_a_change_wait() {
    let caught = CaughtUp::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut held = pin!(caught.changed());
    assert_eq!(held.as_mut().poll(&mut cx), Poll::Pending);
    caught.hold("projector", &stream(1));
    assert_eq!(held.as_mut().poll(&mut cx), Poll::Ready(()));
    let mut released = pin!(caught.changed());
    caught.release("projector", &stream(2));
    assert_eq!(
        released.as_mut().poll(&mut cx),
        Poll::Pending,
        "not held: no change"
    );
    caught.release("projector", &stream(1));
    assert_eq!(released.as_mut().poll(&mut cx), Poll::Ready(()));
}

/// Why: a serve that ends leaves nothing held: a stream it held is no
/// longer served, so it names none.
#[test]
fn a_clear_lets_go_of_the_held_streams() {
    let caught = CaughtUp::new();
    caught.mark("projector");
    caught.hold("projector", &stream(1));
    caught.clear(["projector"]);
    assert_eq!(caught.held("projector"), []);
}

/// Why: a halted subscription is told from one holding a parked stream by
/// HALTED alone (decision 14.163): its runtime says it is halted, and the
/// readiness reports it beside DEGRADED (decision 14.166).
#[test]
fn a_halted_subscription_reports_halted_beside_degraded() {
    let caught = CaughtUp::new();
    caught.mark("projector");
    caught.hold("projector", &stream(1));
    let none = LetterCount::default();
    let halted = caught.readiness("projector", ComponentKind::Projector, none, true);
    use ReadinessCondition::{Degraded, Halted};
    assert_eq!(halted.conditions().collect::<Vec<_>>(), [Degraded, Halted]);
    let parked = caught.readiness("projector", ComponentKind::Projector, none, false);
    assert_eq!(parked.conditions().collect::<Vec<_>>(), [Degraded]);
}
