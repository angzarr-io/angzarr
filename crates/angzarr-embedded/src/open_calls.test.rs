//! Which calls are open together ([`OpenCalls`]), each interleaving forced: a call
//! ends when its test says so.

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use futures_channel::oneshot;

use super::*;
use crate::toys::cover;

const BROKE_OFF: &str = "broke off";

/// A call that answers what is sent it.
async fn answers(told: oneshot::Receiver<Result<(), &'static str>>) -> Result<(), &'static str> {
    told.await.expect("the test says")
}

fn broke_off(error: &&'static str) -> bool {
    *error == BROKE_OFF
}

fn poll<F: Future>(call: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

fn upcaster() -> Program {
    Program::Upcaster("account".to_string())
}

/// Why (C-2447): a command's old events may have ended the upcaster, and an event that
/// was open beside it would lose a try for it. The command waits for nobody: its caller
/// would be kept waiting by an event he knows nothing of.
#[test]
fn a_command_at_the_upcaster_is_open_beside_an_event_and_waits_for_none() {
    let calls = OpenCalls::default();
    let step = calls.step(("view", &cover("account", 1)), false);
    let (of_command, told) = oneshot::channel();
    let mut command = pin!(calls.called(upcaster(), None, (answers(told), broke_off)));
    let (of_event, told) = oneshot::channel();
    let mut event = pin!(calls.called(upcaster(), Some(&step), (answers(told), broke_off)));
    assert!(poll(command.as_mut()).is_pending());
    assert!(poll(event.as_mut()).is_pending());
    of_event.send(Err(BROKE_OFF)).unwrap();
    assert_eq!(poll(event), Poll::Ready(Err(BROKE_OFF)));
    assert!(step.was_beside() && step.is_suspect());

    // The event again, alone: only once the command has ended.
    step.begins_again();
    let (of_event, told) = oneshot::channel();
    let mut event = pin!(calls.called(upcaster(), Some(&step), (answers(told), broke_off)));
    assert!(poll(event.as_mut()).is_pending());
    let (of_another, told) = oneshot::channel();
    let mut another = pin!(calls.called(upcaster(), None, (answers(told), broke_off)));
    assert!(poll(another.as_mut()).is_pending());
    of_another.send(Ok(())).unwrap();
    assert_eq!(poll(another), Poll::Ready(Ok(())), "it was begun at once");
    of_command.send(Err(BROKE_OFF)).unwrap();
    assert_eq!(poll(command), Poll::Ready(Err(BROKE_OFF)));
    of_event.send(Err(BROKE_OFF)).unwrap();
    assert_eq!(poll(event), Poll::Ready(Err(BROKE_OFF)));
    assert!(!step.was_beside(), "it was open alone: a try");
}

/// Why: of two calls that a program ended with, the one that hears of it second
/// finds nothing open beside it any more, and would count a try.
#[test]
fn the_second_to_hear_of_the_end_was_open_beside_the_first_all_the_same() {
    let calls = OpenCalls::default();
    let steps = [1, 2].map(|n| calls.step(("view", &cover("account", n)), false));
    let program = || Program::Handler("view".to_string());
    let (ends, told): (Vec<_>, Vec<_>) = [(); 2].map(|()| oneshot::channel()).into_iter().unzip();
    let mut open: Vec<_> = (steps.iter().zip(told))
        .map(|(step, told)| {
            Box::pin(calls.called(program(), Some(step), (answers(told), broke_off)))
        })
        .collect();
    for call in &mut open {
        assert!(poll(call.as_mut()).is_pending());
    }
    for (end, mut call) in ends.into_iter().zip(open) {
        end.send(Err(BROKE_OFF)).unwrap();
        assert!(poll(call.as_mut()).is_ready());
    }
    assert!(steps
        .iter()
        .all(|step| step.was_beside() && step.is_suspect()));
}

/// Why: two handlers whose old events the one upcaster takes are at rest in different
/// hubs. Each has its own to give alone, and neither may wait for the other's end while
/// the other waits for its own.
#[test]
fn suspects_of_two_handlers_at_one_upcaster_do_not_wait_for_each_others_turn() {
    let calls = OpenCalls::default();
    let steps = ["view", "wallet"].map(|name| calls.step((name, &cover("account", 1)), true));
    for step in &steps {
        assert!(poll(pin!(calls.turn(step))).is_ready());
        let call = async { Ok::<_, &str>(()) };
        let called = calls.called(upcaster(), Some(step), (call, broke_off));
        assert_eq!(poll(pin!(called)), Poll::Ready(Ok(())));
    }
}

/// Why: a suspect whose step is dropped, by a runtime that cuts it off, would keep every
/// other event of its handler waiting for good.
#[test]
fn a_suspect_that_is_dropped_keeps_nobody_waiting() {
    let calls = OpenCalls::default();
    let suspect = calls.step(("view", &cover("account", 1)), true);
    assert!(poll(pin!(calls.turn(&suspect))).is_ready());
    let next = calls.step(("view", &cover("account", 2)), true);
    let other = calls.step(("view", &cover("account", 3)), false);
    assert!(calls.is_behind(&other) && poll(pin!(calls.turn(&next))).is_pending());
    drop(suspect);
    assert!(poll(pin!(calls.turn(&next))).is_ready());
    drop(next);
    assert!(!calls.is_behind(&other) && poll(pin!(calls.cleared(&other))).is_ready());
}
