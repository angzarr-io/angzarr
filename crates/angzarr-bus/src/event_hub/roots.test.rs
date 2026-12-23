//! When a message is answered, as sequences of what the hub tells the roots,
//! with no store and no executor.

use std::time::Duration;

use super::super::fixture::{event, key};
use super::super::Answer;
use super::{Left, Roots, KEPT};

/// A message of root 1 that told of `head`, its ticket its name.
fn came(roots: &mut Roots<char>, head: u64, ticket: char) -> Option<char> {
    roots.came(&key(1), head, None, Some(ticket))
}

/// Why: a position past the event is one half of the promise. The messages it
/// passed are answered, and one it did not is kept for the next turn.
#[test]
fn a_position_answers_the_messages_it_passed() {
    let mut roots = Roots::new();
    assert_eq!(came(&mut roots, 1, 'a'), None);
    assert_eq!(came(&mut roots, 3, 'b'), None);
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), Left::At(1)), ['a']);
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), Left::At(3)), ['b']);
}

/// Why: the mark is the other half. It answers what waited, and what comes
/// until the next step; and not what comes during that step, which may be
/// about to remove it.
#[test]
fn a_mark_answers_what_comes_until_the_next_step_begins() {
    let mut roots = Roots::new();
    came(&mut roots, 9, 'a');
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), Left::Marked { more: true }), ['a']);
    assert_eq!(came(&mut roots, 10, 'b'), Some('b'), "at once");
    roots.begin(&key(1));
    assert_eq!(came(&mut roots, 11, 'c'), None, "a step runs");
    assert_eq!(roots.end(&key(1), Left::At(10)), Vec::<char>::new());
}

/// Why: a stream its handler is paused on is forgotten here, however many
/// wait for a person. Its next message is a turn, which looks at the store: a
/// release may have come meanwhile, which this is not told of.
#[test]
fn a_paused_streams_mark_is_not_remembered() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), Left::Marked { more: false }), ['a']);
    assert!(roots.roots.is_empty());
    assert_eq!(came(&mut roots, 2, 'b'), None);
}

/// Why: with nothing saved nothing is done: the messages are sent back, to
/// come again after the delay the stream is held for. A step another copy
/// overtook says nothing of the messages at all.
#[test]
fn a_step_that_saved_nothing_answers_nothing_done() {
    let after = Duration::from_secs(4);
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), Left::Moved), Vec::<char>::new());
    roots.begin(&key(1));
    let unsaved = Left::Unsaved(after);
    assert_eq!(roots.end(&key(1), unsaved), ['a']);
    assert_eq!(unsaved.answer(), Answer::Again(after));
}

/// Why: a turn that touched nothing: a position that cannot be read, or a sync
/// call that is cancelled before its write. If the mark stood it stands, and
/// answers what came meanwhile and what comes next. If none did, the messages
/// wait for a turn that says.
#[test]
fn a_turn_that_touched_nothing_puts_the_mark_back() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), Left::AsItWas), Vec::<char>::new());
    roots.begin(&key(1));
    assert_eq!(roots.end(&key(1), Left::Marked { more: true }), ['a']);

    roots.begin(&key(1));
    assert_eq!(came(&mut roots, 2, 'b'), None, "a step runs");
    assert_eq!(roots.end(&key(1), Left::AsItWas), ['b']);
    assert_eq!(came(&mut roots, 3, 'c'), Some('c'));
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
    assert!(roots.end(&key(1), Left::At(1000)).is_empty());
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
    assert_eq!(roots.end(&key(2), Left::At(1)), ['a']);
    roots.came(&key(3), 1, Some(large(0)), None);
    assert!(roots.begin(&key(3)).is_some());
}

/// Why: a stop has to know every message left, with the head it told of: the
/// stream it names may have been told of by nothing else.
#[test]
fn what_is_left_is_taken_whole() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.came(&key(2), 7, None, Some('b'));
    let mut left = roots.into_waiting();
    left.sort_by_key(|(_, _, ticket)| *ticket);
    assert_eq!(left, [(key(1), 1, 'a'), (key(2), 7, 'b')]);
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
