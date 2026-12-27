//! When a message is answered, as sequences of what the hub tells the roots,
//! with no store and no executor.

use angzarr_proto::time::TimeLimit;
use std::time::Duration;

use angzarr_ports::Touched;
use angzarr_proto::v1::EventPage;
use angzarr_proto::CodedError;

use super::super::fixture::{event, key, ledger};
use super::super::reader::Ended;
use super::super::Answer;
use super::{Roots, KEPT};

/// A message of root 1 that told of `head`, its ticket its name.
fn came(roots: &mut Roots<char>, head: u64, ticket: char) {
    roots.came(&key(1), head, ticket);
}

/// The position is `next`, and nothing is left.
fn at(next: u64) -> Ended {
    let end = Some(next);
    Ended::At { next, end }
}

fn away(after: Duration) -> Ended {
    let error = CodedError::panicked();
    Ended::Away {
        at: Some(0),
        after: TimeLimit::from(after).into(),
        error,
    }
}

/// A turn that gave the event up.
fn stopped() -> Ended {
    Ended::Stopped {
        let_go: 0..1,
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
    assert_eq!(
        away(after).answer(),
        Answer::Again(TimeLimit::from(after).into())
    );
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

impl<T> Roots<T> {
    /// How many streams have an entry, and the bytes of the events kept.
    pub(crate) fn holds(&self) -> (usize, usize) {
        (self.roots.len(), self.kept)
    }

    /// Of how many streams it remembers what was handed.
    pub(crate) fn handed_on(&self) -> usize {
        self.handed.len()
    }
}

/// The events at `sequences` of the ledger of `root`, as a commit tells of
/// them.
fn wrote(root: u8, sequences: std::ops::Range<u64>) -> Touched {
    let pages: Vec<_> = sequences.map(event).collect();
    Touched::wrote(ledger(root), &pages)
}

/// The sequences of the events of root 1 that wait from `next` on.
fn run(roots: &mut Roots<char>, next: u64) -> Vec<u64> {
    let run = roots.run(&key(1), next, 64);
    run.iter().map(EventPage::plain_sequence).collect()
}

/// Why (8a.2): the events of a stream wait in one entry, however they came: told
/// late, twice, or with one missing between them. What is given is what follows
/// on, up to the first that is missing, and nothing is left once the position is
/// past them all.
#[test]
fn events_wait_in_order_in_one_entry_and_leave_nothing() {
    let mut roots = Roots::new();
    for told in [6..8, 4..5, 6..7, 9..10] {
        roots.told(&key(1), &wrote(1, told));
    }
    assert_eq!(roots.roots.len(), 1);
    assert_eq!(roots.waiting(&key(1), 3), (Some(4), false));
    assert_eq!(run(&mut roots, 4), [4]);
    assert_eq!(roots.waiting(&key(1), 6), (Some(6), false));
    assert_eq!(run(&mut roots, 6), [6, 7]);
    assert_eq!(run(&mut roots, 6), [6, 7], "kept: an attempt may fail");
    assert_eq!(roots.waiting(&key(1), 8), (Some(9), false), "8 is missing");
    assert_eq!(roots.waiting(&key(1), 10), (None, false));
    assert_eq!(roots.kept, 0);
    roots.begin(&key(1));
    assert!(roots.end(&key(1), &at(10)).is_empty());
    assert!(roots.roots.is_empty());
}

/// Why: the events that wait behind one that failed are nobody's soon, and a
/// letter can stand for weeks. All are let go, with their room; and what the turn
/// is said to have seen ends where the letter's write began: an event told of
/// since then is the stream's next one, whose turn hands the failed one again.
#[test]
fn what_is_let_go_leaves_no_event_and_says_how_far_it_went() {
    let mut roots: Roots<char> = Roots::new();
    roots.told(&key(1), &wrote(1, 0..1));
    roots.begin(&key(1));
    let (known, writing, _) = roots.steps(&key(1));
    assert_eq!(known, 1);
    roots.told(&key(1), &wrote(1, 1..3));
    roots.told(&key(1), &Touched::at(ledger(1), u64::MAX));
    writing.close();
    roots.told(&key(1), &wrote(1, 3..4));
    assert_eq!(roots.let_go(&key(1)), 3, "not the head of one who guessed");
    assert_eq!((run(&mut roots, 0), roots.kept), (vec![], 0));
    roots.end(&key(1), &stopped());
    assert!(roots.roots.is_empty());
}

/// Why: a purge's tombstone stands for every event before it. Those that wait
/// are deleted: given, a handler would do what it was told to forget.
#[test]
fn a_tombstone_takes_the_events_that_wait_before_it() {
    let mut roots = Roots::new();
    roots.told(&key(1), &wrote(1, 4..7));
    let tombstone = angzarr_ports::tombstone::page(7, Default::default());
    roots.told(&key(1), &Touched::wrote(ledger(1), &[tombstone]));
    roots.told(&key(1), &wrote(1, 8..9));
    assert_eq!(roots.waiting(&key(1), 5), (Some(5), false), "none missing");
    assert_eq!(run(&mut roots, 5), [7, 8]);
}

/// Why (C-2297): large events on many streams, with the handler behind on all:
/// the events are a help and not a need, and past the limit they are dropped. The
/// message is still kept, and there is room again once an event is handled, or
/// let go.
#[test]
fn events_past_the_byte_limit_are_not_kept() {
    let large = |root: u8| {
        let mut page = event(0);
        if let Some(angzarr_proto::v1::event_page::Body::Event(any)) = &mut page.body {
            any.value = vec![0; KEPT / 2].into();
        }
        Touched::wrote(ledger(root), &[page])
    };
    let mut roots = Roots::new();
    roots.told(&key(1), &large(1));
    roots.told(&key(1), &large(1));
    roots.told(&key(2), &large(2));
    roots.came(&key(2), 1, 'a');
    assert_eq!(
        roots.waiting(&key(1), 0),
        (Some(0), false),
        "told of twice, once"
    );
    assert_eq!(
        roots.waiting(&key(2), 0),
        (None, false),
        "no room beside it"
    );
    assert_eq!(roots.end(&key(2), &at(1)), ['a']);
    roots.waiting(&key(1), 1);
    roots.told(&key(3), &large(3));
    assert_eq!(roots.waiting(&key(3), 0), (Some(0), false));
    roots.let_go(&key(3));
    roots.told(&key(2), &large(2));
    assert_eq!(roots.waiting(&key(2), 0), (Some(0), false));
}

/// Why: a stream that is handled is told of again only when it is written, which
/// may be never. What its handler was given is over with the turn that gave it:
/// kept, the events of streams at rest would take the room of all that come.
#[test]
fn a_stream_handled_to_its_end_leaves_nothing() {
    let mut roots: Roots<char> = Roots::new();
    roots.told(&key(1), &wrote(1, 0..3));
    roots.begin(&key(1));
    roots.waiting(&key(1), 0);
    roots.end(&key(1), &at(2));
    assert_eq!(run(&mut roots, 2), [2], "not handled yet");
    roots.begin(&key(1));
    roots.end(&key(1), &at(3));
    assert_eq!(roots.holds(), (0, 0));
}

/// Why: two commits can tell of their events in the other order. One told of late,
/// below events that were let go, is let go with them: no turn is owed that would
/// take it, and it would stay for good.
#[test]
fn an_event_told_of_late_below_what_was_let_go_goes_with_it() {
    let mut roots: Roots<char> = Roots::new();
    roots.told(&key(1), &wrote(1, 0..1));
    roots.told(&key(1), &wrote(1, 2..3));
    roots.begin(&key(1));
    let (_, writing, _) = roots.steps(&key(1));
    writing.close();
    let let_go = 0..roots.let_go(&key(1));
    roots.told(&key(1), &wrote(1, 1..2));
    let error = CodedError::unhandled();
    let ended = let_go.clone();
    roots.end(&key(1), &Ended::Stopped { let_go, error });
    assert!(!roots.stopped(&key(1), &ended));
    assert_eq!(roots.holds(), (0, 0));
}

/// Why: a notice can come after the one of the delete that took its event. Kept, the
/// event would be given after an earlier tombstone, and its step be refused, again
/// and again without a pause.
#[test]
fn an_event_told_of_after_its_delete_is_not_kept() {
    let mut roots: Roots<char> = Roots::new();
    let deleted = angzarr_ports::tombstone::page(8, Default::default());
    roots.told(&key(1), &Touched::wrote(ledger(1), &[deleted]));
    roots.told(&key(1), &wrote(1, 6..7));
    let given = roots.run(&key(1), 6, 9);
    let given: Vec<u64> = given.iter().map(EventPage::plain_sequence).collect();
    assert_eq!(given, [8]);
}

/// Why (ruling 592): a save that nobody has the events of is remembered for each stream.
/// One entry that outlives it for every stream that ever had one fills the memory.
#[test]
fn a_save_whose_events_did_not_come_is_forgotten_with_its_turn() {
    let claim = |from, head| Touched {
        from,
        ..Touched::at(ledger(1), head)
    };
    let stop = |head| Ended::Stopped {
        let_go: 0..head,
        error: CodedError::panicked(),
    };
    // It landed; it did not; its first event is a dead letter; the handler is paused.
    for (ended, forgotten) in [
        (at(3), true),
        (at(1), true),
        (stop(3), true),
        (Ended::Paused { at: 0 }, true),
        (stop(2), false),
        (away(Duration::ZERO), false),
    ] {
        let mut roots = Roots::<char>::new();
        roots.told(&key(1), &claim(0, 3));
        roots.begin(&key(1));
        assert_eq!(roots.goes_to(&key(1), 3, 0), 3, "it may be there yet");
        assert_eq!(roots.goes_to(&key(1), 3, 1), 1, "another has its place");
        assert_eq!(roots.goes_to(&key(1), 4, 1), 4, "more was told of");
        assert_eq!(roots.goes_to(&key(1), 3, 1), 1);
        roots.end(&key(1), &ended);
        assert_eq!(roots.unseen.is_empty(), forgotten, "{ended:?}");
    }
}
