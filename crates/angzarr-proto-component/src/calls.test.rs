//! Why: over gRPC a command goes out in parts, its history event by event and
//! the command last (handler-contract.md section 9). Logic on the other side
//! has to see the very call that logic in the coordinator's process sees, and
//! of a stream that is not whole it must see nothing.

use angzarr_proto::v1::{CommandPage, FactPage};

use super::*;

fn cover() -> Option<Cover> {
    Some(Cover {
        aggregate: "order".to_string(),
        ..Cover::default()
    })
}

fn page(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        ..EventPage::default()
    }
}

fn snapshot(sequence: u64) -> Snapshot {
    Snapshot {
        sequence: Some(Sequence::at(sequence)),
        ..Snapshot::default()
    }
}

/// `order`'s stream: a state as of `state`, then the events `from..to`.
fn stream(state: Option<u64>, events: std::ops::Range<u64>, head: u64) -> EventBook {
    EventBook {
        cover: cover(),
        snapshot: state.map(snapshot),
        pages: events.map(page).collect(),
        next_sequence: Some(Sequence::at(head)),
    }
}

fn handle(history: EventBook) -> HandleCall {
    HandleCall {
        history,
        window: vec![page(3)],
        command: CommandBook {
            cover: cover(),
            page: Some(CommandPage::default()),
        },
        recorded_at: Some(Timestamp::default()),
    }
}

fn record(history: EventBook) -> RecordCall {
    RecordCall {
        history,
        fact: ReferenceBook {
            cover: cover(),
            page: Some(FactPage::default()),
        },
        recorded_at: Some(Timestamp::default()),
    }
}

/// The histories there are: each with the head that its last event or its
/// starting state says, which no part carries.
fn histories() -> [EventBook; 4] {
    [
        stream(None, 0..0, 0),
        stream(None, 0..5, 5),
        stream(Some(4), 5..7, 7),
        stream(Some(4), 5..5, 5),
    ]
}

/// The logic at the far end sees the call that was made, the head of its
/// stream too, and each event was a message of its own.
#[test]
fn a_call_comes_whole_out_of_its_parts() {
    for history in histories() {
        let events = history.pages.len() + usize::from(history.snapshot.is_some());
        let call = handle(history.clone());
        let parts = call.parts();
        assert_eq!(parts.len(), events + 2, "the window's page, the command");
        assert_eq!(HandleCall::gathered(parts), Some(call));
        let call = record(history);
        let parts = call.parts();
        assert_eq!(parts.len(), events + 1);
        assert_eq!(RecordCall::gathered(parts), Some(call));
    }
}

/// A stream without its input, with something after it, or with a part of
/// no kind known is no call: history alone would be decided on as whole.
#[test]
fn a_stream_that_is_not_whole_is_no_call() {
    let whole = handle(stream(None, 0..2, 2)).parts();
    let mut cut = whole.clone();
    cut.pop();
    let mut more = whole.clone();
    more.push(whole[0].clone());
    let mut unknown = whole;
    unknown[1].part = None;
    for parts in [Vec::new(), cut, more, unknown] {
        assert_eq!(HandleCall::gathered(parts), None);
    }
    let whole = record(stream(None, 0..2, 2)).parts();
    let mut cut = whole.clone();
    cut.pop();
    let mut more = whole.clone();
    more.push(whole[0].clone());
    let mut unknown = whole;
    unknown[1].part = None;
    for parts in [Vec::new(), cut, more, unknown] {
        assert_eq!(RecordCall::gathered(parts), None);
    }
}

/// Parts out of their order are no call: the head of a stream is read off its last
/// event, so logic would decide on a state that the stream never had, and what it
/// answers would be put after an event that is not the last.
#[test]
fn parts_out_of_their_order_are_no_call() {
    let whole = handle(stream(Some(4), 5..7, 7)).parts();
    // The snapshot, two events, the window's page, the command.
    let [state, five, six, window, command] = [0, 1, 2, 3, 4].map(|n| &whole[n]);
    for parts in [
        vec![state, state, five, six, window, command],
        vec![five, state, six, window, command],
        vec![window, state, five, six, command],
        vec![state, five, window, six, command],
        vec![state, six, five, window, command],
        vec![state, five, five, window, command],
        vec![state, five, six, window, window, command],
        vec![state, window, five, six, command],
    ] {
        let parts = parts.into_iter().cloned().collect();
        assert_eq!(HandleCall::gathered(parts), None);
    }
    let whole = record(stream(Some(4), 5..7, 7)).parts();
    let [state, five, six, fact] = [0, 1, 2, 3].map(|n| &whole[n]);
    for parts in [
        vec![state, state, five, six, fact],
        vec![five, six, state, fact],
        vec![state, six, five, fact],
        vec![state, five, five, fact],
    ] {
        let parts = parts.into_iter().cloned().collect();
        assert_eq!(RecordCall::gathered(parts), None);
    }
}

/// An event that its snapshot holds already would be applied twice.
#[test]
fn an_event_that_the_snapshot_holds_is_no_part_of_a_call() {
    let call = handle(stream(Some(4), 4..7, 7));
    assert_eq!(HandleCall::gathered(call.parts()), None);
}

/// Each payload of a load is a message of its own, in its stream's order.
#[test]
fn a_load_to_upcast_is_its_payloads() {
    let sent = |sequence| UpcastRequest {
        input: Some(crate::v1::upcast_request::Input::Event(page(sequence))),
        serialization: None,
    };
    let call = UpcastCall {
        payloads: vec![sent(0), sent(1)],
    };
    assert_eq!(call.parts(), call.payloads);
    assert_eq!(UpcastCall::gathered(call.parts()), Some(call));
}
