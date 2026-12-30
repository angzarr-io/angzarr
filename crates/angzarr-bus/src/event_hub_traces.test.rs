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
    world.disk.commit_in(1, 5, "missed");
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
        in_trace(3, "put back"),
        in_trace(4, "put back"),
        in_trace(5, "later"),
    ];
    assert_eq!(world.ledger.traces(), want);
}

/// Why: only the trace of what follows an event put back needs the stream's end. A store
/// that cannot say it for a moment costs that trace, and neither the operator's answer
/// nor an event: a failure told here would be of something that nobody lost.
#[test]
fn an_event_put_back_goes_on_though_the_store_cannot_say_how_far() {
    let mut world = World::one_a_call();
    world.disk.commit_in(1, 3, "missed");
    let hub = world.start(1);
    world.disk.hide_heads();
    let act = || Some(Arc::new(trace("put back")));
    let went = world.finish(within(act(), || hub.put_back(&key(1), 0)));
    assert_eq!(went.map(|called| called.turned), Ok(Turned::To { next: 1 }));
    world.run();
    let want = [in_trace(0, "put back"), in_trace(1, "put back"), (2, None)];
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

/// Why (MANAGE-TRACE-001): what waits for a slow handler is bounded, so a stream's
/// later commits have no trace kept. An event of theirs handled in another request's
/// would have whoever looks at that one see work that is none of his.
#[test]
fn an_event_whose_trace_was_not_kept_is_in_no_other_requests() {
    let mut world = World::one_a_call();
    let _hub = world.start(1);
    let open = world.ledger.waits_on(2);
    world.disk.commit(2, 1);
    world.run();
    for sequence in 0..100 {
        world.disk.commit_in(1, 1, &sequence.to_string());
    }
    drop(open);
    world.run();
    let traces = world.ledger.traces().split_off(1);
    assert_eq!(traces.len(), 100);
    for (sequence, trace) in traces {
        let trace = trace.expect("told of");
        assert!(trace.is_empty() || trace == sequence.to_string(), "{trace}");
        assert_eq!(trace.is_empty(), sequence >= 64, "{sequence}");
    }
}

/// Why (MANAGE-TRACE-001): an event recorded in no trace was not missed: it was told
/// of, and waits. One that comes after it in a trace is another request's, which had
/// nothing to do with it, told of with it or later.
#[test]
fn an_event_that_came_in_no_trace_is_not_in_that_of_the_next() {
    for told_of_together in [false, true] {
        let mut world = World::one_a_call();
        let _hub = world.start(1);
        let open = world.ledger.waits_on(2);
        world.disk.commit(2, 1);
        world.run();
        world.disk.commit(1, 2);
        if !told_of_together {
            world.run();
        }
        world.disk.commit_in(1, 1, "later");
        drop(open);
        world.run();
        let traces = world.ledger.traces().split_off(1);
        let empty = |sequence| in_trace(sequence, "");
        let want = [empty(0), empty(1), in_trace(2, "later")];
        assert_eq!(traces, want, "together: {told_of_together}");
    }
}

/// Why: the traces kept are of what waits. Were those of handled events counted, a
/// stream that never waits would have its later events begin traces of their own.
#[test]
fn a_stream_that_goes_on_has_each_event_in_its_own_trace_for_good() {
    let mut world = World::one_a_call();
    let _hub = world.start(1);
    let sequences = 0..200;
    for sequence in sequences.clone() {
        world.disk.commit_in(1, 1, &sequence.to_string());
        world.run();
    }
    let want: Vec<_> = sequences.map(|n| in_trace(n, &n.to_string())).collect();
    assert_eq!(world.ledger.traces(), want);
}

/// Why (MANAGE-TRACE-004): a program with no traces pays for none. The headers that
/// others' messages bring are not kept for each stream that waits.
#[test]
fn what_messages_bring_is_not_kept_for_a_handler_that_traces_nothing() {
    let mut world = World::untraced();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 1);
    broker.publish_in(1, 0, "first");
    world.run();
    assert_eq!(world.ledger.traces(), [(0, None)]);
}
