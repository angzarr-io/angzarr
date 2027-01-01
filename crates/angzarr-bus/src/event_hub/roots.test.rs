//! When a message is answered, as sequences of what the hub tells the roots,
//! with no store and no executor.

use angzarr_proto::time::TimeLimit;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{Timestamp, Touched, WireTime};
use angzarr_proto::v1::EventPage;
use angzarr_proto::CodedError;

use super::super::fixture::{event, key, ledger, trace};
use super::super::reader::{Ended, Why};
use super::{Roots, KEPT};

/// When a turn ends, and how long a stream that stopped then waits.
const NOW: Duration = Duration::from_secs(5);
const LATER: Duration = Duration::from_secs(60);

/// A message of root 1 that told of `head`, its ticket its name.
fn came(roots: &mut Roots<char>, head: u64, ticket: char) {
    roots.came(&key(1), (head, false), ticket);
}

/// The position is `next`, and nothing is left.
fn at(next: u64) -> Ended {
    Ended::At { next, end: next }
}

fn away(after: Duration) -> Ended {
    let error = CodedError::panicked();
    Ended::Away {
        at: Some(0),
        failures: 1,
        after: TimeLimit::from(after).into(),
        later: TimeLimit::from(after * 2).into(),
        why: Why::Away,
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

/// Why: a position past the event is what the broker is promised. The messages it
/// passed are answered, and one it did not is kept for the next turn.
#[test]
fn a_position_answers_the_messages_it_passed() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    came(&mut roots, 3, 'b');
    roots.begin(&key(1), 0);
    assert_eq!(roots.end(&key(1), &at(1), NOW, LATER).answered, ['a']);
    roots.begin(&key(1), 0);
    assert_eq!(roots.end(&key(1), &at(3), NOW, LATER).answered, ['b']);
}

/// Why: a turn that handled nothing sends every message back, those that came
/// while it ran among them. Kept, one would have the event that failed tried again
/// at once, or stay in the broker's window for as long as a suspension lasts.
#[test]
fn a_turn_that_handled_nothing_keeps_no_message() {
    for ended in [stopped(), Ended::Paused { at: 0 }, away(Duration::ZERO)] {
        let mut roots = Roots::new();
        came(&mut roots, 9, 'a');
        roots.begin(&key(1), 0);
        came(&mut roots, 11, 'b');
        assert_eq!(roots.end(&key(1), &ended, NOW, LATER).answered, ['a', 'b']);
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
    roots.begin(&key(1), 0);
    came(&mut roots, 1, 'b');
    came(&mut roots, 2, 'c');
    assert_eq!(roots.end(&key(1), &at(1), NOW, LATER).answered, ['a', 'b']);
    roots.begin(&key(1), 0);
    assert_eq!(roots.end(&key(1), &at(2), NOW, LATER).answered, ['c']);
}

/// Why: an event can be on the broker twice, and each of the two messages holds a place
/// in the broker's window until it is answered. The hub does not know them from one that
/// was sent again, so it answers all.
#[test]
fn each_message_that_came_for_an_event_is_answered() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1), 0);
    came(&mut roots, 1, 'b');
    came(&mut roots, 1, 'c');
    let stopped = stopped();
    assert_eq!(
        roots.end(&key(1), &stopped, NOW, LATER).answered,
        ['a', 'b', 'c']
    );
    assert!(roots.roots.is_empty());
}

/// Why: a turn that did not end, its caller gone or its task dropped, says
/// nothing of the messages: they wait for one that does, those that came
/// during it among them.
#[test]
fn a_turn_that_did_not_end_leaves_its_messages() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    roots.begin(&key(1), 0);
    came(&mut roots, 2, 'b');
    roots.dropped(&key(1));
    roots.begin(&key(1), 0);
    let stopped = stopped();
    assert_eq!(
        roots.end(&key(1), &stopped, NOW, LATER).answered,
        ['a', 'b']
    );
    roots.begin(&key(1), 0);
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
/// them: in a trace, which is to go wherever they do.
fn wrote(root: u8, sequences: std::ops::Range<u64>) -> Touched {
    let pages: Vec<_> = sequences.map(event).collect();
    let mut touched = [Touched::wrote(ledger(root), &pages)];
    Touched::within(&mut touched, Some(&Arc::new(trace("a commit's"))));
    let [touched] = touched;
    touched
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
    assert_eq!(roots.waiting(&key(1), 3), Some(4));
    assert_eq!(run(&mut roots, 4), [4]);
    assert_eq!(roots.waiting(&key(1), 6), Some(6));
    assert_eq!(run(&mut roots, 6), [6, 7]);
    assert_eq!(run(&mut roots, 6), [6, 7], "kept: an attempt may fail");
    assert_eq!(roots.waiting(&key(1), 8), Some(9), "8 is missing");
    assert_eq!(roots.waiting(&key(1), 10), None);
    assert_eq!(roots.kept, 0);
    roots.begin(&key(1), 0);
    assert!(roots.end(&key(1), &at(10), NOW, LATER).answered.is_empty());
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
    roots.begin(&key(1), 0);
    let (known, writing, _) = roots.steps(&key(1));
    assert_eq!(known, 1);
    roots.told(&key(1), &wrote(1, 1..3));
    roots.told(&key(1), &Touched::at(ledger(1), u64::MAX));
    writing.close();
    roots.told(&key(1), &wrote(1, 3..4));
    assert_eq!(roots.let_go(&key(1)), 3, "not the head of one who guessed");
    assert_eq!((run(&mut roots, 0), roots.kept), (vec![], 0));
    roots.end(&key(1), &stopped(), NOW, LATER);
    let causes = roots.causes(&key(1));
    let known = [0, 2, 3].map(|sequence| causes.end_of(sequence));
    assert_eq!(known, [Some(4); 3], "the trace of the next one alone");
    roots.begin(&key(1), 0);
    roots.end(&key(1), &at(4), NOW, LATER);
    assert!(roots.roots.is_empty());
}

/// Why: a suspension can last for months, and each stream told of meanwhile by a notice
/// that brings no event but a trace would keep an entry until it ends.
#[test]
fn a_stream_of_a_suspended_handler_leaves_nothing() {
    let mut roots: Roots<char> = Roots::new();
    let mut touched = [Touched::at(ledger(1), 3)];
    Touched::within(&mut touched, Some(&Arc::new(trace("a commit's"))));
    roots.told(&key(1), &touched[0]);
    roots.begin(&key(1), 0);
    roots.let_go(&key(1));
    roots.end(&key(1), &Ended::Paused { at: 0 }, NOW, LATER);
    assert!(roots.roots.is_empty());
}

/// Why: a delete's tombstone stands for every event before it. Those that wait
/// are deleted: given, a handler would do what it was told to forget.
#[test]
fn a_tombstone_takes_the_events_that_wait_before_it() {
    let mut roots = Roots::new();
    roots.told(&key(1), &wrote(1, 4..7));
    let tombstone = angzarr_ports::tombstone::page(7, Default::default());
    roots.told(&key(1), &Touched::wrote(ledger(1), &[tombstone]));
    roots.told(&key(1), &wrote(1, 8..9));
    assert_eq!(roots.waiting(&key(1), 5), Some(5), "none missing");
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
    roots.came(&key(2), (1, false), 'a');
    assert_eq!(roots.waiting(&key(1), 0), Some(0), "told of twice, once");
    assert_eq!(roots.waiting(&key(2), 0), None, "no room beside it");
    assert_eq!(roots.end(&key(2), &at(1), NOW, LATER).answered, ['a']);
    roots.waiting(&key(1), 1);
    roots.told(&key(3), &large(3));
    assert_eq!(roots.waiting(&key(3), 0), Some(0));
    roots.let_go(&key(3));
    roots.told(&key(2), &large(2));
    assert_eq!(roots.waiting(&key(2), 0), Some(0));
}

/// Why: a stream that is handled is told of again only when it is written, which
/// may be never. What its handler was given is over with the turn that gave it:
/// kept, the events of streams at rest would take the room of all that come.
#[test]
fn a_stream_handled_to_its_end_leaves_nothing() {
    let mut roots: Roots<char> = Roots::new();
    roots.told(&key(1), &wrote(1, 0..3));
    roots.begin(&key(1), 0);
    roots.waiting(&key(1), 0);
    roots.end(&key(1), &at(2), NOW, LATER);
    assert_eq!(run(&mut roots, 2), [2], "not handled yet");
    roots.begin(&key(1), 0);
    roots.end(&key(1), &at(3), NOW, LATER);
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
    roots.begin(&key(1), 0);
    let (_, writing, _) = roots.steps(&key(1));
    writing.close();
    let let_go = 0..roots.let_go(&key(1));
    roots.told(&key(1), &wrote(1, 1..2));
    let error = CodedError::unhandled();
    let ended = let_go.clone();
    roots.end(&key(1), &Ended::Stopped { let_go, error }, NOW, LATER);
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

/// A turn of the stream of `root` that ended so at `now`, a broker having told of it.
fn ends(roots: &mut Roots<char>, root: u8, ended: &Ended, now: Duration) {
    roots.came(&key(root), (1, false), 'a');
    roots.begin(&key(root), 0);
    roots.end(&key(root), ended, now, LATER);
}

/// Why (ruling 634): what had come waits for the next try, and what is new does not, unless
/// another copy was brought it before.
#[test]
fn a_held_stream_gives_back_what_had_come_until_its_next_try() {
    let mut roots = Roots::new();
    assert_eq!(
        roots.waits(&key(1), (1, true), NOW),
        None,
        "no try is known"
    );
    ends(&mut roots, 1, &away(LATER), NOW);
    let soon = NOW + LATER - Duration::from_millis(1);
    let waits = |root, of, now| roots.waits(&key(root), of, now).is_some();
    assert!(waits(1, (1, false), soon));
    assert!(!waits(1, (2, false), NOW), "it is new");
    assert!(waits(1, (2, true), NOW), "another copy had it");
    assert!(!waits(1, (2, true), NOW + LATER), "it is due");
    assert!(!waits(2, (1, false), NOW), "another stream's");
    assert!(roots.wakes(&key(1), 2));
    assert!(!roots.wakes(&key(1), 1) && !roots.wakes(&key(2), 1));
}

/// Why (ruling 634): the next try is caused by one message, often that of the event itself.
/// What waits behind it is not new for that, however this copy was told of it: by a message
/// that waits, was given back or was brought before, by a commit, or by whoever had the stream
/// handed.
#[test]
fn what_was_told_of_by_a_try_is_never_new_again() {
    for told in 0..5 {
        let mut roots = Roots::new();
        roots.begin(&key(1), if told == 0 { 9 } else { 1 });
        match told {
            1 => drop(roots.came(&key(1), (9, false), 'a')),
            2 => roots.told(&key(1), &wrote(1, 0..9)),
            _ => {}
        }
        roots.end(&key(1), &away(LATER), NOW, LATER);
        match told {
            3 => roots.gives_back(&key(1), 9),
            4 => drop(roots.came(&key(1), (9, true), 'a')),
            _ => {}
        }
        ends(&mut roots, 1, &away(LATER), NOW + LATER);
        assert!(!roots.wakes(&key(1), 9), "case {told}");
        assert!(roots.wakes(&key(1), 10), "case {told}");
    }
}

/// Why (rulings 633 and 903, HANDLER-ACT-002, BUS-FEED-006): the act that another copy is at
/// may be going on still, and a busy stream would use up its crashes within seconds.
#[test]
fn a_new_event_waits_for_another_copy_and_after_a_crash() {
    for (now, wakes) in [
        (Why::Away, true),
        (Why::NeedAway, true),
        (Why::Crashed, false),
        (Why::Elsewhere, false),
    ] {
        let mut roots = Roots::new();
        let mut held = away(LATER);
        if let Ended::Away { why, .. } = &mut held {
            *why = now;
        }
        ends(&mut roots, 1, &held, NOW);
        assert_eq!(
            roots.waits(&key(1), (99, false), NOW).is_some(),
            !wakes,
            "{now:?}"
        );
        assert_eq!(roots.wakes(&key(1), 99), wakes, "{now:?}");
    }
}

/// Why: a turn that handled nothing, as of a caller whose event was handled before, leaves
/// the stream held. Any other ends that, one that gave the event up among them, or there
/// would be an entry for each stream that ever waited.
#[test]
fn a_turn_ends_the_hold_unless_it_did_nothing() {
    for (ended, waits) in [
        (at(0), true),
        (at(1), false),
        (stopped(), false),
        (Ended::Paused { at: 0 }, false),
    ] {
        let mut roots = Roots::new();
        ends(&mut roots, 1, &away(LATER), NOW);
        ends(&mut roots, 1, &ended, NOW);
        assert_eq!(roots.pauses.len(), usize::from(waits), "{ended:?}");
    }
}

/// The events of a stream at `sequences`, each recorded at the second of its number.
fn dated(sequences: Range<u64>) -> Touched {
    let pages: Vec<_> = sequences.map(dated_event).collect();
    Touched::wrote(ledger(1), &pages)
}

fn dated_event(second: u64) -> EventPage {
    let recorded = Timestamp::UNIX_EPOCH + Duration::from_secs(second);
    let meta = angzarr_proto::v1::EventMeta {
        recorded_at: Some(WireTime::of(recorded)),
        ..Default::default()
    };
    EventPage {
        meta: Some(meta),
        ..event(second)
    }
}

/// Why (ruling 870): an operator is told how long the oldest event has waited, wherever it
/// waits: for its turn, with the handler at it, and with its stream held, though nothing of
/// it is kept then. One that is given up is a dead letter, and told of as that; and where no
/// broker brings the events, the store says what waits.
#[test]
fn the_oldest_event_is_known_wherever_it_waits() {
    let second = |second| Some(Timestamp::UNIX_EPOCH + Duration::from_secs(second));
    let mut roots: Roots<char> = Roots::new();
    roots.told(&key(1), &dated(3..5));
    assert_eq!(roots.oldest(), None, "the store knows");
    roots.is_a_brokers();
    assert_eq!(roots.oldest(), second(3), "it waits for its turn");

    // One that was missing before those.
    roots.begin(&key(1), 0);
    roots.has_in_hand(&key(1), Some(&dated_event(2)));
    assert_eq!(roots.oldest(), second(2), "the handler is at it");
    roots.end(&key(1), &away(LATER), NOW, LATER);
    assert_eq!(roots.oldest(), second(2), "its stream is held");
    roots.begin(&key(1), 0);
    roots.end(&key(1), &away(LATER), NOW, LATER);
    assert_eq!(roots.oldest(), second(2), "the position could not be read");

    ends(&mut roots, 1, &at(4), NOW);
    assert_eq!(roots.oldest(), second(4), "it goes on");
    roots.begin(&key(1), 0);
    roots.has_in_hand(&key(1), Some(&dated_event(4)));
    roots.let_go(&key(1));
    roots.end(&key(1), &stopped(), NOW, LATER);
    assert_eq!(roots.oldest(), None, "it has its dead letter");
}

/// Why: another copy may handle an event that this one was handed, and this one hears
/// of the stream never again: remembered, it would stay for good.
#[test]
fn what_a_broker_brought_is_not_remembered_as_handed() {
    let mut roots = Roots::new();
    came(&mut roots, 1, 'a');
    assert!(roots.handing(&key(1), 0, 0..1));
    assert!(roots.handed.is_empty());
}
