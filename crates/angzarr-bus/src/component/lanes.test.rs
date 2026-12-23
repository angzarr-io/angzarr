//! What runs next, with no executor, clock or channel: each rule of the
//! lanes as a sequence of what the dispatcher tells them.

use std::time::Duration;

use angzarr_ports::{Touched, UnixTime};
use angzarr_proto::v1::Cover;

use super::super::fixture::{ended, held, ledger, more, unreachable_target};
use super::super::{Behind, Hold, Outcome};
use super::{Lanes, Work};

/// The instant `seconds` after the epoch.
fn at(seconds: u64) -> UnixTime {
    UnixTime::from_since_epoch(Duration::from_secs(seconds))
}

fn wrote(root: u8, head: u64) -> Touched {
    let stream = ledger(root);
    Touched { stream, head }
}

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

/// What the lanes give next at `now`, in short.
#[derive(Debug, PartialEq)]
enum Next {
    Book(Cover, u64),
    Call(Cover, char),
    Nothing,
}

fn book(root: u8, head: u64) -> Next {
    Next::Book(ledger(root), head)
}

fn call(root: u8, name: char) -> Next {
    Next::Call(ledger(root), name)
}

fn next(lanes: &mut Lanes<char>, now: u64) -> Next {
    match lanes.next(at(now)) {
        Some(Work::Book(behind)) => Next::Book(behind.stream, behind.head),
        Some(Work::Call { stream, call }) => Next::Call(stream, call),
        None => Next::Nothing,
    }
}

/// The hold the next book of the lanes follows.
fn next_hold(lanes: &mut Lanes<char>, now: u64) -> Option<Hold> {
    match lanes.next(at(now)) {
        Some(Work::Book(Behind { hold, .. })) => hold,
        other => panic!("a book, not {other:?}"),
    }
}

/// Lanes told of a stream of root 1 up to 3, its book given and `how` its
/// outcome at 0.
fn after(how: Outcome) -> Lanes<char> {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3));
    assert_eq!(next(&mut lanes, 0), book(1, 3));
    lanes.finished(&ledger(1), how, at(0));
    lanes
}

/// Why: memory follows the streams behind, not the events: a burst on one
/// stream is one entry. The highest head wins even when it was told first,
/// for a commit told late must not hide a later one.
#[test]
fn a_thousand_notices_of_one_stream_are_one_entry() {
    let mut lanes = Lanes::new();
    for head in (1..=1000).rev() {
        lanes.notice(wrote(1, head));
    }
    assert_eq!(next(&mut lanes, 0), book(1, 1000));
    lanes.finished(&ledger(1), ended(1000), at(0));
    assert_eq!(next(&mut lanes, 0), Next::Nothing);
    assert!(lanes.lanes.is_empty(), "and nothing is kept of it");
}

/// Why: a stream's events are in order only if one instance has it at a
/// time, so what arrives meanwhile waits; and it is not lost, though the
/// book given did not go that far.
#[test]
fn a_stream_an_instance_has_is_given_to_no_other_and_keeps_what_arrives() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3));
    assert_eq!(next(&mut lanes, 0), book(1, 3));
    lanes.notice(wrote(1, 5));
    lanes.call(ledger(1), 'a');
    assert_eq!(next(&mut lanes, 0), Next::Nothing);

    lanes.finished(&ledger(1), ended(3), at(0));

    assert_eq!(next(&mut lanes, 0), call(1, 'a'));
    lanes.finished(&ledger(1), ended(3), at(0));
    assert_eq!(next(&mut lanes, 0), book(1, 5));
}

/// Why: a component away for long has streams thousands of events behind.
/// Read book by book, each goes to the back of the line after one, so a long
/// gap keeps no other stream out.
#[test]
fn a_long_gap_lets_other_streams_in() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 900));
    lanes.notice(wrote(2, 1));
    lanes.notice(wrote(3, 1));
    assert_eq!(next(&mut lanes, 0), book(1, 900));
    lanes.finished(&ledger(1), more(200), at(0));

    assert_eq!(next(&mut lanes, 0), book(2, 1));
    assert_eq!(next(&mut lanes, 0), book(3, 1));
    assert_eq!(next(&mut lanes, 0), book(1, 900), "and then goes on");
}

/// Why: a stream told of again keeps the place it has: were it moved to the
/// back, a stream written all the time would never be handed.
#[test]
fn a_stream_told_of_again_keeps_its_place() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 1));
    lanes.notice(wrote(2, 1));
    lanes.notice(wrote(1, 2));
    assert_eq!(next(&mut lanes, 0), book(1, 2));
}

/// Why: a call that moved the position past what the stream was told of has
/// done the notice's work (a synchronous call to a projector, then the
/// commit's notice); one that did not leaves it owed.
#[test]
fn a_call_that_moved_the_position_leaves_the_notice_nothing() {
    let mut lanes = Lanes::new();
    lanes.call(ledger(1), 'a');
    lanes.notice(wrote(1, 4));
    assert_eq!(next(&mut lanes, 0), call(1, 'a'));
    lanes.finished(&ledger(1), ended(4), at(0));
    assert_eq!(next(&mut lanes, 0), Next::Nothing);

    lanes.call(ledger(1), 'b');
    lanes.notice(wrote(1, 6));
    assert_eq!(next(&mut lanes, 0), call(1, 'b'));
    lanes.finished(&ledger(1), more(5), at(0));
    assert_eq!(next(&mut lanes, 0), book(1, 6));
}

/// Why: neither kind may starve the other on one stream. Calls that keep
/// coming would keep its events for ever; a long gap read book by book would
/// keep a waiting caller past its deadline.
#[test]
fn a_streams_calls_and_its_books_take_turns() {
    let mut lanes = Lanes::new();
    for name in ['a', 'b', 'c'] {
        lanes.call(ledger(1), name);
    }
    lanes.notice(wrote(1, 9));
    let mut given = Vec::new();
    for _ in 0..5 {
        given.push(next(&mut lanes, 0));
        lanes.finished(&ledger(1), more(1), at(0));
    }
    let turns = [
        call(1, 'a'),
        book(1, 9),
        call(1, 'b'),
        book(1, 9),
        call(1, 'c'),
    ];
    assert_eq!(given, turns);
}

/// Why: a failure must not take an instance while it waits, nor be tried
/// again before its delay, nor need anyone to come back for it.
#[test]
fn a_held_stream_gives_its_place_to_another_and_comes_back() {
    let mut lanes = after(held(seconds(5)));
    lanes.notice(wrote(2, 1));
    assert_eq!(next(&mut lanes, 0), book(2, 1));
    assert_eq!(next(&mut lanes, 4), Next::Nothing);
    assert_eq!(lanes.wake_at(), Some(at(5)));

    assert_eq!(next(&mut lanes, 5), book(1, 3));
    assert_eq!(lanes.wake_at(), None);
}

/// Why: an event that arrives says nothing about the failure, so it does not
/// end the hold: were it to, a busy stream would be tried without a delay.
/// What it says is kept.
#[test]
fn a_notice_to_a_held_stream_waits_with_it() {
    let mut lanes = after(held(seconds(5)));
    lanes.notice(wrote(1, 7));
    assert_eq!(next(&mut lanes, 4), Next::Nothing);
    assert_eq!(next(&mut lanes, 5), book(1, 7));
}

/// Why: the delay grows with the failures in a row, and "in a row" ends with
/// a success: the step is given the count, and the error.
#[test]
fn an_attempt_is_told_of_the_failures_in_a_row_before_it() {
    let mut lanes = after(held(seconds(1)));
    let first = Hold {
        failures: 1,
        error: unreachable_target(),
    };
    assert_eq!(next_hold(&mut lanes, 1), Some(first));
    lanes.finished(&ledger(1), held(seconds(1)), at(1));
    let second = next_hold(&mut lanes, 2).expect("held again");
    assert_eq!(second.failures, 2);

    lanes.finished(&ledger(1), more(1), at(2));

    assert_eq!(next_hold(&mut lanes, 2), None, "it moved");
}

/// Why: a caller asks now; its failure is its own to hear, so a hold does
/// not keep a call. One that moved the stream ends the hold (nothing is
/// stuck there any more), and one that was cancelled changes nothing.
#[test]
fn a_call_to_a_held_stream_is_tried_at_once() {
    let mut lanes = after(held(seconds(5)));
    lanes.call(ledger(1), 'a');
    assert_eq!(next(&mut lanes, 1), call(1, 'a'));
    assert_eq!(lanes.wake_at(), None, "an instance has it");
    lanes.abandoned(&ledger(1));
    assert_eq!(next(&mut lanes, 4), Next::Nothing, "still held");
    assert_eq!(lanes.wake_at(), Some(at(5)), "to the same end");

    lanes.call(ledger(1), 'b');
    assert_eq!(next(&mut lanes, 4), call(1, 'b'));
    lanes.finished(&ledger(1), more(2), at(4));
    assert_eq!(next(&mut lanes, 4), book(1, 3), "it moved");
}

/// Why: events that arrive while a book fails are owed as the book is. Were
/// the hold to remember the book alone, they would wait for the stream's next
/// event, which may never come.
#[test]
fn what_arrives_during_a_failing_book_is_held_with_it() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3));
    assert_eq!(next(&mut lanes, 0), book(1, 3));
    lanes.notice(wrote(1, 7));
    lanes.finished(&ledger(1), held(seconds(5)), at(0));
    assert_eq!(next(&mut lanes, 5), book(1, 7));
}

/// Why: only the step knows where the stream ends: a root resumed from its
/// mark is told of at no known head, and a remote reader may be behind the
/// feed that told of it. Were the head to decide, such a stream would be
/// tried again at once, for ever.
#[test]
fn a_stream_read_to_its_end_is_owed_nothing_whatever_head_was_told() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, u64::MAX));
    assert_eq!(next(&mut lanes, 0), book(1, u64::MAX));
    lanes.finished(&ledger(1), ended(3), at(0));
    assert_eq!(next(&mut lanes, 0), Next::Nothing);

    lanes.call(ledger(1), 'a');
    assert_eq!(next(&mut lanes, 0), call(1, 'a'));
    lanes.finished(&ledger(1), more(4), at(0));
    assert_eq!(next(&mut lanes, 0), book(1, 4), "a call says so as well");
}

/// Why: whoever tells of a stream may have left something for the step to
/// find (a broker's message to answer, a mark released), after the step last
/// looked and before it ended. One more turn finds it; the head says nothing
/// about it, for a message is sent again at the head it had.
#[test]
fn a_stream_told_of_while_an_instance_has_it_gets_one_more_turn() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 8));
    assert_eq!(next(&mut lanes, 0), book(1, 8));
    lanes.notice(wrote(1, 8));
    lanes.finished(&ledger(1), ended(8), at(0));
    assert_eq!(next(&mut lanes, 0), book(1, 8));
    lanes.finished(&ledger(1), ended(8), at(0));
    assert_eq!(next(&mut lanes, 0), Next::Nothing, "one, not for ever");
}

/// Why: a call can be the first to find a stream stuck. It is held as if a
/// notice had found it, and tried again though no notice came.
#[test]
fn a_call_can_hold_a_stream_nobody_told_of() {
    let mut lanes = Lanes::new();
    lanes.call(ledger(1), 'a');
    assert_eq!(next(&mut lanes, 0), call(1, 'a'));
    lanes.finished(&ledger(1), held(seconds(5)), at(0));
    assert_eq!(next(&mut lanes, 5), book(1, 0));
}

/// Why: a parked stream waits for a person, not for a delay, so it takes no
/// room here. Whoever releases it tells of it again.
#[test]
fn a_parked_stream_is_forgotten_until_it_is_told_of_again() {
    let mut lanes = after(Outcome::Parked);
    assert_eq!(next(&mut lanes, 9), Next::Nothing);
    assert!(lanes.lanes.is_empty());
    lanes.notice(wrote(1, 3));
    assert_eq!(next(&mut lanes, 9), book(1, 3));
}

/// Why: the release of a park can come while the step that found it parked
/// still runs, and it tells of the stream at a head told of before. Dropped
/// with the park, the release would be lost and the stream wait for its next
/// event.
#[test]
fn a_release_during_the_step_that_found_a_park_is_not_lost() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3));
    assert_eq!(next(&mut lanes, 0), book(1, 3));
    lanes.notice(wrote(1, 3));
    lanes.finished(&ledger(1), Outcome::Parked, at(0));
    assert_eq!(next(&mut lanes, 0), book(1, 3));
}

/// Why: an instance dropped in the middle of a book has handled nothing for
/// sure; the book is owed as before, with what came since.
#[test]
fn a_book_whose_instance_was_dropped_is_owed_again() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3));
    assert_eq!(next(&mut lanes, 0), book(1, 3));
    lanes.notice(wrote(1, 4));
    lanes.abandoned(&ledger(1));
    assert_eq!(next(&mut lanes, 0), book(1, 4));
}

/// Why: a call taken back must leave nothing: neither itself, nor a turn its
/// stream no longer needs, nor the stream. While an instance is stuck,
/// callers that come and give up would otherwise fill the memory.
#[test]
fn a_call_withdrawn_leaves_nothing_behind() {
    let mut lanes = Lanes::new();
    lanes.call(ledger(1), 'a');
    lanes.call(ledger(1), 'b');
    lanes.withdraw(&ledger(1), |call| *call == 'a');
    assert_eq!(next(&mut lanes, 0), call(1, 'b'));
    lanes.finished(&ledger(1), ended(0), at(0));

    lanes.call(ledger(1), 'c');
    lanes.withdraw(&ledger(1), |_| true);
    lanes.withdraw(&ledger(2), |_| true);

    assert_eq!(next(&mut lanes, 0), Next::Nothing);
    assert!(lanes.lanes.is_empty() && lanes.ready.is_empty());
}

/// Why: "held for ever" is a delay a step may answer; it must hold, not
/// overflow into a hold already over.
#[test]
fn a_hold_past_what_the_clock_counts_does_not_end() {
    let mut lanes = after(held(Duration::MAX));
    assert_eq!(next(&mut lanes, u64::from(u32::MAX)), Next::Nothing);
}

/// Why: two streams held to the same instant are two holds; the second must
/// not take the first one's place and leave it held for ever.
#[test]
fn two_holds_that_end_together_both_end() {
    let mut lanes = after(held(seconds(5)));
    lanes.notice(wrote(2, 1));
    assert_eq!(next(&mut lanes, 0), book(2, 1));
    lanes.finished(&ledger(2), held(seconds(5)), at(0));
    assert_eq!(next(&mut lanes, 5), book(1, 3));
    assert_eq!(next(&mut lanes, 5), book(2, 1));
}

/// Why: a stop answers the calls it accepted, on a stream with a book owed
/// too, and starts no book; it wakes for no hold; and it names every book
/// owed once: waiting, held, or with an instance that never came back.
#[test]
fn closed_lanes_give_calls_alone_and_name_every_book_owed() {
    let mut lanes = after(held(seconds(5)));
    lanes.notice(wrote(2, 1));
    lanes.notice(wrote(3, 2));
    lanes.call(ledger(3), 'a');
    lanes.call(ledger(3), 'b');
    lanes.notice(wrote(4, 4));
    assert_eq!(next(&mut lanes, 0), book(2, 1));
    lanes.close();

    assert_eq!(next(&mut lanes, 0), call(3, 'a'));
    lanes.finished(&ledger(3), ended(0), at(0));
    assert_eq!(next(&mut lanes, 9), call(3, 'b'));
    lanes.finished(&ledger(3), ended(0), at(9));
    assert_eq!(next(&mut lanes, 9), Next::Nothing);
    assert_eq!(lanes.wake_at(), None);

    let mut owed = lanes.unhandled();
    owed.sort_by_key(|behind| behind.head);
    let streams: Vec<_> = owed.into_iter().map(|b| (b.stream, b.head)).collect();
    let all = [
        (ledger(2), 1),
        (ledger(3), 2),
        (ledger(1), 3),
        (ledger(4), 4),
    ];
    assert_eq!(streams, all);
}
