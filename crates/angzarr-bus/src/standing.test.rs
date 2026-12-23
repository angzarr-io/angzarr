use angzarr_ports::HeldCovers as _;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use angzarr_ports::LetterCount;
use angzarr_proto::v1::{ComponentKind, Cover, ReadinessCondition};

use super::{Filled, Standing};
use crate::Settle;

/// A waker that remembers it was woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A name never served is not current: a host must not report a
/// subscription the hub does not serve as current.
#[test]
fn a_name_never_served_is_not_current() {
    let caught = Standing::new();
    assert!(!caught.is("projector"));
}

/// One subscription attached says nothing of another: the signal is per
/// subscription, never the hub's as a whole.
#[test]
fn an_attach_is_its_subscriptions_alone() {
    let caught = Standing::new();
    caught.attached("fast");
    assert!(caught.is("fast"));
    assert!(!caught.is("slow"), "another subscription is not served");
}

/// A clone is the same signal: the host holds one while the hub, serving,
/// marks through its own.
#[test]
fn a_clone_sees_the_hubs_attaches() {
    let caught = Standing::new();
    let host = caught.clone();
    caught.attached("projector");
    assert!(host.is("projector"));
}

/// A serve that ends clears what it served, and only that: a host must
/// not report a subscription nothing serves as current.
#[test]
fn a_clear_unserves_the_names_given() {
    let caught = Standing::new();
    caught.attached("a");
    caught.attached("b");
    caught.clear(["a"]);
    assert!(!caught.is("a"));
    assert!(caught.is("b"), "a name not cleared stays served");
}

/// A wait resolves at once for a subscription already current: a host
/// that starts watching late is not left waiting for a change that
/// happened before it looked.
#[test]
fn a_wait_on_a_current_subscription_resolves_at_once() {
    let caught = Standing::new();
    caught.attached("projector");
    let mut cx = Context::from_waker(Waker::noop());
    let mut wait = pin!(caught.wait("projector"));
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
}

/// A wait is woken by the attach, not found by polling: a host learns the
/// subscription is served with no loop of its own. Another subscription's
/// attach wakes it but does not resolve it.
#[test]
fn a_wait_is_woken_by_its_subscriptions_attach_and_resolves_on_it_alone() {
    let caught = Standing::new();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let mut wait = pin!(caught.wait("slow"));
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending);
    caught.attached("fast");
    assert!(woken.0.swap(false, Ordering::SeqCst), "a change wakes it");
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Pending, "not its own");
    caught.attached("slow");
    assert!(woken.0.load(Ordering::SeqCst), "its attach wakes it");
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()));
}

fn stream(n: u8) -> Cover {
    Cover {
        aggregate: format!("order-{n}"),
        ..Cover::default()
    }
}

fn conditions(caught: &Standing, name: &str, letters: LetterCount) -> Vec<ReadinessCondition> {
    let readiness = caught.readiness(name, ComponentKind::Projector, letters, false);
    readiness.conditions().collect()
}

/// Why: a stream held at a failure makes its handler degraded (decision
/// 14.166), and a host is told which stream, so it tells stuck from busy;
/// once the position moves it is current again.
#[test]
fn a_held_stream_is_degraded_named_until_released() {
    let caught = Standing::new();
    caught.attached("projector");
    caught.hold("projector", &stream(1));
    caught.hold("projector", &stream(1));
    assert!(!caught.is("projector"), "a held stream is not current");
    let none = LetterCount::default();
    let readiness = caught.readiness("projector", ComponentKind::Projector, none, false);
    assert_eq!(readiness.held_covers(), [stream(1)], "named, once");
    assert_eq!(
        conditions(&caught, "projector", none),
        [ReadinessCondition::Degraded]
    );
    caught.release("projector", &stream(1));
    assert!(caught.is("projector"), "released, current again");
    assert_eq!(conditions(&caught, "projector", none), []);
}

/// Why: no condition says a subscription is caught up or behind (decision
/// 14.166): one not served reports nothing for it, and the letters given
/// are reported DEGRADED whether it is served or not.
#[test]
fn the_letters_given_are_reported_and_no_catch_up_is() {
    let caught = Standing::new();
    let letters = LetterCount {
        unreplayed_letters: 1,
        undelivered_outputs: 0,
    };
    let none = LetterCount::default();
    assert_eq!(conditions(&caught, "projector", none), []);
    use ReadinessCondition::Degraded;
    assert_eq!(conditions(&caught, "projector", letters), [Degraded]);
    caught.attached("projector");
    assert_eq!(conditions(&caught, "projector", letters), [Degraded]);
}

/// Why: a host watching readiness is woken by each change of standing, a
/// held stream and its release included, not only by an attach.
#[test]
fn a_hold_and_a_release_wake_a_change_wait() {
    let caught = Standing::new();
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
    let caught = Standing::new();
    caught.attached("projector");
    caught.hold("projector", &stream(1));
    caught.clear(["projector"]);
    assert_eq!(caught.held("projector"), []);
}

/// Why: a halted subscription is told from one holding a parked stream by
/// HALTED alone (decision 14.163): its runtime says it is halted, and the
/// readiness reports it beside DEGRADED (decision 14.166).
#[test]
fn a_halted_subscription_reports_halted_beside_degraded() {
    let caught = Standing::new();
    caught.attached("projector");
    caught.hold("projector", &stream(1));
    let none = LetterCount::default();
    let halted = caught.readiness("projector", ComponentKind::Projector, none, true);
    use ReadinessCondition::{Degraded, Halted};
    assert_eq!(halted.conditions().collect::<Vec<_>>(), [Degraded, Halted]);
    let parked = caught.readiness("projector", ComponentKind::Projector, none, false);
    assert_eq!(parked.conditions().collect::<Vec<_>>(), [Degraded]);
}

/// Why: a triggered catch-up (decision 14.166) is answered by the serve
/// that runs its subscription, never by another's: a catch-up taken by the
/// wrong serve would hand a stream to a handler that does not read it.
#[test]
fn a_catch_up_is_taken_by_the_serve_of_its_subscription_alone() {
    let caught = Standing::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut asking = pin!(caught.asking());
    let mut asked = pin!(caught.catch_up("slow", stream(1), 3));
    assert_eq!(asked.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(
        asking.as_mut().poll(&mut cx),
        Poll::Ready(()),
        "the ask rings"
    );
    assert!(caught.take(|name| name == "fast").is_empty(), "not its");
    let mut taken = caught.take(|name| name == "slow");
    assert_eq!(taken.len(), 1);
    let one = taken.remove(0);
    assert_eq!((one.stream.clone(), one.head), (stream(1), 3));
    let filled = Filled {
        settle: Settle::Handled,
        lettered: 0,
    };
    caught.answer(one, filled);
    assert_eq!(asked.as_mut().poll(&mut cx), Poll::Ready(Ok(filled)));
}

/// Why: a serve that ends before it answers a catch-up must not lose it:
/// the operator's call would never return. Asked again, the next serve
/// takes it.
#[test]
fn a_catch_up_its_serve_dropped_is_asked_again() {
    let caught = Standing::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut asked = pin!(caught.catch_up("projector", stream(1), 2));
    assert_eq!(asked.as_mut().poll(&mut cx), Poll::Pending);
    let taken = caught.take(|_| true);
    caught.clear(["projector"]);
    taken.into_iter().for_each(|one| caught.again(one));
    assert_eq!(caught.take(|_| true).len(), 1, "asked again");
}

/// Why: a triggered catch-up asks the subscription's sources (the
/// diagnostic lists their streams), known from its subscribe, whether or
/// not a serve runs it.
#[test]
fn a_subscriptions_sources_outlast_its_serve() {
    let caught = Standing::new();
    caught.subscribed("projector", &["order".to_string()]);
    caught.attached("projector");
    caught.clear(["projector"]);
    assert_eq!(caught.sources("projector"), Some(vec!["order".to_string()]));
    assert_eq!(caught.sources("other"), None);
}

/// Decision 14.164: a serve that ended on a store lost for good is never
/// served again (only a restart mends the store), so a catch-up waiting
/// for the next serve would wait forever: a start that waits on one
/// would never return. Every catch-up asked before the loss, taken by
/// the serve and dropped with it, or asked after, is answered with the
/// loss's cause at once.
#[test]
fn a_store_lost_for_good_answers_every_catch_up_with_its_cause() {
    let caught = Standing::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut waiting = pin!(caught.catch_up("projector", stream(1), 2));
    let mut taken = pin!(caught.catch_up("projector", stream(2), 2));
    assert_eq!(waiting.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(taken.as_mut().poll(&mut cx), Poll::Pending);
    let mut running = caught.take(|_| true);
    let in_serve = running.pop().expect("both were asked");
    caught.again(running.remove(0));
    let cause = coded_diagnostic::Report::new("angzarr-bus-test-lost");
    caught.lost(cause.clone());
    caught.again(in_serve);
    let lost = Poll::Ready(Err(cause.clone()));
    assert_eq!(waiting.as_mut().poll(&mut cx), lost, "asked before");
    assert_eq!(taken.as_mut().poll(&mut cx), lost, "dropped by the serve");
    let mut after = pin!(caught.catch_up("projector", stream(3), 2));
    assert_eq!(after.as_mut().poll(&mut cx), lost, "asked after");
    assert!(caught.take(|_| true).is_empty(), "none left for a serve");
}

/// Why: a hub dropped serves nothing again, so a catch-up waiting for its
/// next serve would wait for ever: the host's call would never return.
/// Every catch-up asked before the end, taken by a serve and dropped with
/// it, or asked after, is answered at once, its subscription's component
/// stopped (`ANGZARR_REASON_COMPONENT_STOPPED`, naming it); a store lost
/// for good first still answers with the loss.
#[test]
fn an_ended_hub_answers_every_catch_up_stopped() {
    let caught = Standing::new();
    let mut cx = Context::from_waker(Waker::noop());
    let mut waiting = pin!(caught.catch_up("projector", stream(1), 2));
    let mut taken = pin!(caught.catch_up("projector", stream(2), 2));
    assert_eq!(waiting.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(taken.as_mut().poll(&mut cx), Poll::Pending);
    let mut running = caught.take(|_| true);
    let in_serve = running.pop().expect("both were asked");
    caught.again(running.remove(0));
    let stopped = |answer: Poll<Result<Filled, coded_diagnostic::Report>>| match answer {
        Poll::Ready(Err(cause)) => cause.to_string(),
        other => panic!("not answered stopped: {other:?}"),
    };
    let expected = "ANGZARR_REASON_COMPONENT_STOPPED component=projector";
    caught.ended();
    caught.again(in_serve);
    assert_eq!(
        stopped(waiting.as_mut().poll(&mut cx)),
        expected,
        "asked before"
    );
    assert_eq!(
        stopped(taken.as_mut().poll(&mut cx)),
        expected,
        "dropped by the serve"
    );
    let mut after = pin!(caught.catch_up("projector", stream(3), 2));
    assert_eq!(
        stopped(after.as_mut().poll(&mut cx)),
        expected,
        "asked after"
    );
    assert!(caught.take(|_| true).is_empty(), "none left for a serve");
}
