//! When a message is answered, as sequences of what the hub tells the roots,
//! with no store and no executor.

use std::time::Duration;

use angzarr_proto::CodedError;

use super::super::fixture::{event, key};
use super::super::reader::Ended;
use super::super::Answer;
use super::{Roots, KEPT};

/// A message of root 1 that told of `head`, its ticket its name.
fn came(roots: &mut Roots<char>, head: u64, ticket: char) {
    roots.came(&key(1), head, None, Some(ticket));
}

/// The position is `next`, and nothing is left.
fn at(next: u64) -> Ended {
    Ended::At { next, more: false }
}

fn away(after: Duration) -> Ended {
    let error = CodedError::panicked();
    Ended::Away {
        at: Some(0),
        after,
        error,
    }
}

/// A turn that gave the event up.
fn stopped() -> Ended {
    Ended::Stopped {
        saw: 0..1,
        error: CodedError::panicked(),
    }
}

/// Why: a position past the event is one half of the promise. The messages it
/// passed are answered, and one it did not is kept for the next turn.
#[test]
fn a_position_answers_the_messages_it_passed() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    came(&mut roots, 3, 'b');
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), &at(1)), ['a']);
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), &at(3)), ['b']);
}

/// Why: the letter of an event given up is the other half. It answers what
/// waited, whatever head that told of; and not what comes during the turn,
/// which the next one, brought by it, answers: that one may remove the letter.
#[test]
fn a_letter_answers_what_came_before_its_turn() {
    for ended in [stopped(), Ended::Paused { at: 0 }] {
        let mut roots = Roots::new();
        came(&mut roots, 9, 'a');
        roots.begin(&key(1));
        came(&mut roots, 11, 'b');
        assert_eq!(roots.end(&key(1), &ended), ['a']);
        roots.begin(&key(1));
        assert_eq!(roots.end(&key(1), &at(10)), Vec::<char>::new());
        roots.begin(&key(1));
        assert_eq!(roots.end(&key(1), &at(11)), ['b']);
        assert!(roots.roots.is_empty());
    }
}

/// Why: a message sent again during the turn that handles its event is that
/// event's: waiting for a turn nothing brings, it would hold a place in the
/// broker's window.
#[test]
fn a_position_answers_what_came_during_its_turn_too() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1));
    came(&mut roots, 1, 'b');
    came(&mut roots, 2, 'c');
    assert_eq!(roots.end(&key(1), &at(1)), ['b']);
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), &at(2)), ['c']);
}

/// Why: a handler that takes longer than the broker's ack wait has its message
/// sent again for as long as it takes. Each takes the place of the last, or one
/// message would hold two places in the broker's window.
#[test]
fn a_message_sent_again_during_its_turn_takes_the_place_of_the_last() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1));
    came(&mut roots, 1, 'b');
    came(&mut roots, 1, 'c');
    let root = &roots.roots[&key(1)];
    assert_eq!((root.tickets.len(), root.since.len()), (1, 0));
    let stopped = stopped();
    assert_eq!(roots.end(&key(1), &stopped), ['c']);
    assert!(roots.roots.is_empty());
}

/// Why: with nothing saved nothing is done: the messages are sent back, to
/// come again after the delay the stream is held for.
#[test]
fn a_turn_that_saved_nothing_sends_its_messages_back() {
    let after = Duration::from_secs(4);
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), &away(after)), ['a']);
    assert_eq!(away(after).answer(), Answer::Again(after));
}

/// Why: a turn that did not end, its caller gone or its task dropped, says
/// nothing of the messages: they wait for one that does, those that came
/// during it among them.
#[test]
fn a_turn_that_did_not_end_leaves_its_messages() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1));
    came(&mut roots, 2, 'b');
    roots.dropped(&key(1));
    roots.begin(&key(1));
    let stopped = stopped();
    assert_eq!(roots.end(&key(1), &stopped), ['a', 'b']);
    roots.begin(&key(1));
    roots.dropped(&key(1));
    assert!(roots.roots.is_empty(), "nothing is kept of it");
}

/// Why: memory follows the streams, not the events (8a.2). A feed that wants
/// no answer can bring a million events of one stream to a handler that is
/// slow: one entry, and one event. One that carries nothing leaves none.
#[test]
fn a_thousand_notices_of_one_stream_are_one_entry() {
    let mut roots: Roots<char> = Roots::new();
    roots.came(&key(1), 1, None, None);
    assert!(roots.roots.is_empty());
    for sequence in 0..1000 {
        roots.came(&key(1), sequence + 1, Some(event(sequence)), None);
    }
    assert_eq!(roots.roots.len(), 1);
    assert_eq!(roots.kept, super::size(&event(0)));
    assert_eq!(roots.begin(&key(1)), Some(event(0)), "the next to hand");
    assert_eq!(roots.kept, 0);
    assert!(roots.end(&key(1), &at(1000)).is_empty());
    assert!(roots.roots.is_empty());
}

/// Why: large events on many streams, with the handler behind on all: the
/// bodies are a help and not a need, and past the limit they are dropped. The
/// message is still kept, and there is room again once a body is handed.
#[test]
fn events_past_the_byte_limit_are_not_kept() {
    let large = |sequence: u64| {
        let mut page = event(sequence);
        if let Some(angzarr_proto::v1::event_page::Body::Event(any)) = &mut page.body {
            any.value = vec![0; KEPT / 2].into();
        }
        page
    };
    let mut roots = Roots::new();
    for root in 1..=2 {
        roots.came(&key(root), 1, Some(large(0)), Some('a'));
    }
    assert!(roots.begin(&key(1)).is_some());
    assert!(roots.begin(&key(2)).is_none(), "no room beside the first");
    assert_eq!(roots.end(&key(2), &at(1)), ['a']);
    roots.came(&key(3), 1, Some(large(0)), None);
    assert!(roots.begin(&key(3)).is_some());
}

/// Why: a caller that stops waiting must not be kept for as long as its stream
/// is held, one more at each call.
#[test]
fn a_caller_that_left_is_forgotten_at_the_next_call() {
    let mut roots: Roots<char> = Roots::new();
    let (first, gone) = futures_channel::oneshot::channel();
    roots.called(&key(1), 1, first);
    drop(gone);
    let (second, _waits) = futures_channel::oneshot::channel();
    roots.called(&key(1), 1, second);
    let callers = &roots.roots[&key(1)].callers;
    assert_eq!(callers.len(), 1);
}
