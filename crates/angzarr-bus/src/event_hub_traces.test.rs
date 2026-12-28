//! The trace that a handler has each event in: that of the message which brought it,
//! and of one that is read, that of what caused it to be read.

use std::sync::Arc;

use angzarr_ports::trace::within;

use super::fixture::{key, tell, trace, Broker, Does, World};
use super::Turned;

fn in_trace(sequence: u64, name: &str) -> (u64, Option<String>) {
    (sequence, Some(name.to_string()))
}

/// Why (MANAGE-TRACE-001): a trace follows a command to everything that handles its
/// events. Two commands' events that wait together are not of one request.
#[test]
fn an_event_is_handled_in_the_trace_of_the_command_that_recorded_it() {
    let mut world = World::one_a_call();
    let _hub = world.start(1);
    let open = world.ledger.waits_on(2);
    world.disk.commit(2, 1);
    world.run();
    world.disk.commit_in(1, 2, "first");
    world.disk.commit_in(1, 1, "second");
    drop(open);
    world.run();
    let want = [
        (0, None),
        in_trace(0, "first"),
        in_trace(1, "first"),
        in_trace(2, "second"),
    ];
    assert_eq!(world.ledger.traces(), want);
}

/// Why (the owner's ruling 626): what a handler missed is read because a later event
/// showed the gap, so its handling is time that this event's request had to wait.
#[test]
fn a_missed_event_is_handled_in_the_trace_of_the_one_that_showed_the_gap() {
    let mut world = World::one_a_call();
    world.disk.commit_in(1, 2, "missed");
    let _hub = world.start(1);
    world.run();
    world.disk.commit_in(1, 1, "later");
    world.run();
    let want = [0, 1, 2].map(|sequence| in_trace(sequence, "later"));
    assert_eq!(world.ledger.traces(), want);
}

/// Why (C-2407): the tries of one event are three steps under one command. A trace
/// forgotten at the first failure would have the rest begin new ones.
#[test]
fn an_event_that_is_tried_again_stays_in_its_trace() {
    let mut world = World::one_a_call();
    let _hub = world.start(1);
    world.ledger.next_on(1, Does::Away("busy"));
    world.disk.commit_in(1, 1, "first");
    world.run();
    world.pass(std::time::Duration::from_secs(60));
    let want = [in_trace(0, "first"), in_trace(0, "first")];
    assert_eq!(world.ledger.traces(), want);
}

/// Why (C-2404): what an operator has handled is found from his act. An event put back
/// whose stream goes on takes what follows with it, which nobody else had read; what
/// is recorded since is its own request's.
#[test]
fn what_an_operator_has_handled_is_in_the_trace_of_his_act() {
    let mut world = World::one_a_call();
    world.disk.commit_in(1, 3, "missed");
    let hub = world.start(1);
    let act = || Some(Arc::new(trace("backfill")));
    let went = world.finish(within(act(), || hub.backfill(&key(1), 0)));
    assert_eq!(went.map(|called| called.turned), Ok(Turned::To { next: 1 }));
    let act = || Some(Arc::new(trace("put back")));
    let went = world.finish(within(act(), || hub.put_back(&key(1), 1)));
    assert_eq!(went.map(|called| called.turned), Ok(Turned::To { next: 2 }));
    world.disk.commit_in(1, 1, "later");
    world.run();
    let want = [
        in_trace(0, "backfill"),
        in_trace(1, "put back"),
        in_trace(2, "put back"),
        in_trace(3, "later"),
    ];
    assert_eq!(world.ledger.traces(), want);
}

/// Why: whoever waits for a handler has it handle what nobody told of; but an event that
/// came in its own command's trace stays there.
#[test]
fn a_call_lends_its_trace_to_what_nobody_told_of() {
    let mut world = World::one_a_call();
    world.disk.commit_in(1, 1, "missed");
    let hub = world.start(1);
    let call = || Some(Arc::new(trace("call")));
    let deadline = super::Deadline::NONE;
    let called = world.finish(within(call(), || hub.call(&key(1), 1, deadline)));
    assert!(called.is_ok());
    assert_eq!(world.ledger.traces(), [in_trace(0, "call")]);
}

/// Why (MANAGE-TRACE-004): where nobody traces nothing is remembered, and an event
/// that comes in no trace is handled as any other.
#[test]
fn an_event_in_no_trace_is_handled_in_none() {
    let mut world = World::one_a_call();
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    world.ledger.pause(1, true);
    world.disk.commit_in(1, 1, "while suspended");
    world.run();
    world.ledger.pause(1, false);
    tell(&hub, 1, 2);
    world.run();
    assert_eq!(world.ledger.traces(), [(0, None), (1, None)]);
}

/// Why (C-2406): a broker keeps the whole message, so an event that it brings again
/// brings its trace again, to whichever copy of the handler.
#[test]
fn an_event_that_a_broker_brings_again_brings_its_trace() {
    let mut world = World::one_a_call();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Panics);
    world.disk.commit(1, 1);
    broker.publish_in(1, 0, "first");
    world.run();
    drop(hub);
    world.crash();
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.send_again();
    world.run();
    let traces = world.ledger.traces();
    assert_eq!(traces.last(), Some(&in_trace(0, "first")), "{traces:?}");
}
