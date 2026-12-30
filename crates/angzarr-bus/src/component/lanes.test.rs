//! What runs next, with no executor, clock or channel: each rule of the
//! lanes as a sequence of what the dispatcher tells them.

use std::time::Duration;

use angzarr_ports::Touched;
use angzarr_proto::v1::Cover;

use super::super::fixture::{ended, held, ledger, more, unreachable_target};
use super::super::{Behind, Hold, Outcome};
use super::{Lanes, Work};

fn wrote(root: u8, head: u64) -> Touched {
    let stream = ledger(root);
    Touched::at(stream, head)
}

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

/// What the lanes give next, in short.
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

fn next(lanes: &mut Lanes<char>) -> Next {
    match lanes.next() {
        Some(Work::Book(behind)) => Next::Book(behind.stream, behind.head),
        Some(Work::Call { behind, call }) => Next::Call(behind.stream, call),
        None => Next::Nothing,
    }
}

/// The hold the next book of the lanes follows.
fn next_hold(lanes: &mut Lanes<char>) -> Option<Hold> {
    match lanes.next() {
        Some(Work::Book(Behind { hold, .. })) => hold,
        other => panic!("a book, not {other:?}"),
    }
}

/// Lanes told of a stream of root 1 up to 3, its book given and `how` its
/// outcome.
fn after(how: Outcome) -> Lanes<char> {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3), false);
    assert_eq!(next(&mut lanes), book(1, 3));
    lanes.finished(&ledger(1), how);
    lanes
}

/// Why: memory follows the streams behind, not the events: a burst on one
/// stream is one entry. The highest head wins even when it was told first,
/// for a commit told late must not hide a later one.
#[test]
fn a_thousand_notices_of_one_stream_are_one_entry() {
    let mut lanes = Lanes::new();
    for head in (1..=1000).rev() {
        lanes.notice(wrote(1, head), false);
    }
    assert_eq!(next(&mut lanes), book(1, 1000));
    lanes.finished(&ledger(1), ended(1000));
    assert_eq!(next(&mut lanes), Next::Nothing);
    assert!(lanes.lanes.is_empty(), "and nothing is kept of it");
}

/// Why: a stream's events are in order only if one instance has it at a
/// time, so what arrives meanwhile waits; and it is not lost, though the
/// book given did not go that far.
#[test]
fn a_stream_an_instance_has_is_given_to_no_other_and_keeps_what_arrives() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3), false);
    assert_eq!(next(&mut lanes), book(1, 3));
    lanes.notice(wrote(1, 5), false);
    lanes.call(ledger(1), None, 'a');
    assert_eq!(next(&mut lanes), Next::Nothing);

    lanes.finished(&ledger(1), ended(3));

    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.abandoned(&ledger(1));
    assert_eq!(next(&mut lanes), book(1, 5));
}

/// Why: a component away for long has streams thousands of events behind.
/// Read book by book, each goes to the back of the line after one, so a long
/// gap keeps no other stream out.
#[test]
fn a_long_gap_lets_other_streams_in() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 900), false);
    lanes.notice(wrote(2, 1), false);
    lanes.notice(wrote(3, 1), false);
    assert_eq!(next(&mut lanes), book(1, 900));
    lanes.finished(&ledger(1), more(200, 900));

    assert_eq!(next(&mut lanes), book(2, 1));
    assert_eq!(next(&mut lanes), book(3, 1));
    assert_eq!(next(&mut lanes), book(1, 900), "and then goes on");
}

/// Why: a stream told of again keeps the place it has: were it moved to the
/// back, a stream written all the time would never be handed.
#[test]
fn a_stream_told_of_again_keeps_its_place() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 1), false);
    lanes.notice(wrote(2, 1), false);
    lanes.notice(wrote(1, 2), false);
    assert_eq!(next(&mut lanes), book(1, 2));
}

/// Why: a call that moved the position past what the stream was told of has
/// done the notice's work (a synchronous call to a projector, then the
/// commit's notice); one that did not leaves it owed.
#[test]
fn a_call_that_moved_the_position_leaves_the_notice_nothing() {
    let mut lanes = Lanes::new();
    lanes.call(ledger(1), None, 'a');
    lanes.notice(wrote(1, 4), false);
    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.finished(&ledger(1), ended(4));
    assert_eq!(next(&mut lanes), Next::Nothing);

    lanes.call(ledger(1), None, 'b');
    lanes.notice(wrote(1, 6), false);
    assert_eq!(next(&mut lanes), call(1, 'b'));
    lanes.finished(&ledger(1), more(5, 6));
    assert_eq!(next(&mut lanes), book(1, 6));
}

/// Why: neither kind may starve the other on one stream. Calls that keep
/// coming would keep its events for ever; a long gap read book by book would
/// keep a waiting caller past its deadline.
#[test]
fn a_streams_calls_and_its_books_take_turns() {
    let mut lanes = Lanes::new();
    for name in ['a', 'b', 'c'] {
        lanes.call(ledger(1), None, name);
    }
    lanes.notice(wrote(1, 9), false);
    let mut given = Vec::new();
    for _ in 0..5 {
        given.push(next(&mut lanes));
        lanes.finished(&ledger(1), more(1, 9));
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

/// Why: a caller waits for its answer, and a stream that is behind for nobody.
/// A component back after a long absence has a book owed on every stream, and
/// a call behind them all would pass its deadline. So a call goes first,
/// wherever its stream stood, a held one's too; and the books go on after it.
#[test]
fn a_call_goes_before_every_stream_with_books_alone() {
    let mut lanes = after(held(seconds(5)));
    for root in 2..=4 {
        lanes.notice(wrote(root, 1), false);
    }
    lanes.call(ledger(4), None, 'a');
    lanes.call(ledger(9), None, 'b');
    lanes.call(ledger(1), None, 'c');
    assert_eq!(next(&mut lanes), call(4, 'a'));
    lanes.finished(&ledger(4), ended(1));
    assert_eq!(next(&mut lanes), call(9, 'b'));
    assert_eq!(next(&mut lanes), call(1, 'c'));
    lanes.abandoned(&ledger(1));
    assert_eq!(next(&mut lanes), book(2, 1));
    assert_eq!(next(&mut lanes), book(3, 1));
    assert_eq!(next(&mut lanes), Next::Nothing, "4 is done, 1 is held");
}

/// Why: calls are answered in the order they were made, whichever streams
/// they are to; by streams, a caller could be overtaken by a later one for as
/// long as others keep calling. A stream's book keeps its turn between two of
/// its calls, and takes the place of the call it goes before.
#[test]
fn calls_are_answered_in_the_order_they_were_made() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(3, 1), false);
    lanes.notice(wrote(1, 9), false);
    for (root, name) in [(1, 'a'), (1, 'b'), (2, 'c')] {
        lanes.call(ledger(root), None, name);
    }
    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.finished(&ledger(1), more(1, 9));
    assert_eq!(next(&mut lanes), book(1, 9));
    lanes.finished(&ledger(1), more(2, 9));
    assert_eq!(next(&mut lanes), call(1, 'b'));
    assert_eq!(next(&mut lanes), call(2, 'c'));
    assert_eq!(next(&mut lanes), book(3, 1));
}

/// Why: a caller that leaves before its turn takes its place with it, and no
/// more: the stream goes on from the place its events had, not from the back,
/// or callers that come and give up would keep them out for ever.
#[test]
fn a_call_withdrawn_gives_its_stream_the_place_it_had() {
    let mut lanes = Lanes::new();
    for root in 1..=3 {
        lanes.notice(wrote(root, 1), false);
    }
    lanes.call(ledger(2), None, 'a');
    lanes.withdraw(&ledger(2), |_| true);
    for root in 1..=3 {
        assert_eq!(next(&mut lanes), book(root, 1));
    }
}

/// Why: a failure must not take an instance while it waits, nor be tried
/// again before its delay, nor need anyone to come back for it.
#[test]
fn a_held_stream_gives_its_place_to_another_and_comes_back() {
    let mut lanes = after(held(seconds(5)));
    lanes.notice(wrote(2, 1), false);
    assert_eq!(next(&mut lanes), book(2, 1));
    assert_eq!(next(&mut lanes), Next::Nothing);

    lanes.over(&ledger(1));

    assert_eq!(next(&mut lanes), book(1, 3));
}

/// Why: an event that arrives says nothing about the failure, so it does not
/// end the hold: were it to, a busy stream would be tried without a delay.
/// What it says is kept.
#[test]
fn a_notice_to_a_held_stream_waits_with_it() {
    let mut lanes = after(held(seconds(5)));
    lanes.notice(wrote(1, 7), false);
    assert_eq!(next(&mut lanes), Next::Nothing);
    lanes.over(&ledger(1));
    assert_eq!(next(&mut lanes), book(1, 7));
}

/// Why: the delay grows with the failures in a row, and "in a row" ends with
/// a success: the step is given the count, and the error.
#[test]
fn an_attempt_is_told_of_the_failures_in_a_row_before_it() {
    let mut lanes = after(held(seconds(1)));
    lanes.over(&ledger(1));
    let first = Hold {
        failures: 1,
        error: unreachable_target(),
    };
    assert_eq!(next_hold(&mut lanes), Some(first));
    lanes.finished(&ledger(1), held(seconds(1)));
    lanes.over(&ledger(1));
    let second = next_hold(&mut lanes).expect("held again");
    assert_eq!(second.failures, 2);

    lanes.finished(&ledger(1), more(1, 2));

    assert_eq!(next_hold(&mut lanes), None, "it moved");
}

/// Why: a caller asks now; its failure is its own to hear, so a hold does
/// not keep a call. One that moved the stream ends the hold (nothing is
/// stuck there any more), and one that was cancelled changes nothing.
#[test]
fn a_call_to_a_held_stream_is_tried_at_once() {
    let mut lanes = after(held(seconds(5)));
    lanes.call(ledger(1), None, 'a');
    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.abandoned(&ledger(1));
    assert_eq!(next(&mut lanes), Next::Nothing, "still held");

    lanes.call(ledger(1), None, 'b');
    assert_eq!(next(&mut lanes), call(1, 'b'));
    lanes.finished(&ledger(1), more(2, 3));
    assert_eq!(next(&mut lanes), book(1, 3), "it moved");
}

/// Why: a hold can be over while a call runs on its stream. If the call then
/// leaves the stream as it was, nothing says again that the hold is over, and
/// the stream would wait for ever.
#[test]
fn a_hold_that_ends_during_a_call_has_ended() {
    let mut lanes = after(held(seconds(5)));
    lanes.call(ledger(1), None, 'a');
    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.over(&ledger(1));
    lanes.abandoned(&ledger(1));
    assert_eq!(next(&mut lanes), book(1, 3));
}

/// Why: events that arrive while a book fails are owed as the book is. Were
/// the hold to remember the book alone, they would wait for the stream's next
/// event, which may never come.
#[test]
fn what_arrives_during_a_failing_book_is_held_with_it() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3), false);
    assert_eq!(next(&mut lanes), book(1, 3));
    lanes.notice(wrote(1, 7), false);
    lanes.finished(&ledger(1), held(seconds(5)));
    lanes.over(&ledger(1));
    assert_eq!(next(&mut lanes), book(1, 7));
}

/// Why: to the publisher an event that its broker refuses holds up no other. One told of in
/// the pause goes out at once, and one told of while the attempt ran that failed too: else it
/// would wait for the pause's end by how the two crossed. The attempts are counted on, for the
/// pause grows with them.
#[test]
fn what_no_hold_is_to_keep_waiting_runs_at_once() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 1), true);
    assert_eq!(next(&mut lanes), book(1, 1));
    lanes.finished(&ledger(1), held(seconds(5)));
    assert_eq!(next(&mut lanes), Next::Nothing);
    lanes.notice(wrote(1, 1), false);
    assert_eq!(next(&mut lanes), Next::Nothing, "that waits");
    lanes.notice(wrote(1, 2), true);
    assert_eq!(next(&mut lanes), book(1, 2));

    lanes.notice(wrote(1, 3), true);
    lanes.finished(&ledger(1), held(seconds(5)));
    let hold = next_hold(&mut lanes).expect("a third attempt");
    assert_eq!(hold.failures, 2);
    lanes.finished(&ledger(1), held(seconds(5)));
    assert_eq!(next(&mut lanes), Next::Nothing, "each once");
}

/// Why: only the step knows where the stream ends: one that a
/// person asks for is told of at no known head, and a remote reader may be behind the
/// feed that told of it. Were the head to decide, such a stream would be
/// tried again at once, for ever.
#[test]
fn a_stream_read_to_its_end_is_owed_nothing_whatever_head_was_told() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, u64::MAX), false);
    assert_eq!(next(&mut lanes), book(1, u64::MAX));
    lanes.finished(&ledger(1), ended(3));
    assert_eq!(next(&mut lanes), Next::Nothing);

    lanes.call(ledger(1), None, 'a');
    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.finished(&ledger(1), more(4, 5));
    assert_eq!(next(&mut lanes), book(1, 5), "a call says so as well");
}

/// Why: whoever tells of a stream may have left something for the step to
/// find (a broker's message to answer), after the step last
/// looked and before it ended. One more turn finds it; the head says nothing
/// about it, for a message is sent again at the head it had.
#[test]
fn a_stream_told_of_while_an_instance_has_it_gets_one_more_turn() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 8), false);
    assert_eq!(next(&mut lanes), book(1, 8));
    lanes.notice(wrote(1, 8), false);
    lanes.finished(&ledger(1), ended(8));
    assert_eq!(next(&mut lanes), book(1, 8));
    lanes.finished(&ledger(1), ended(8));
    assert_eq!(next(&mut lanes), Next::Nothing, "one, not for ever");
}

/// Why: a call can be the first to find a stream stuck. It is held as if a
/// notice had found it, up to what the call asked for or a notice told of,
/// whichever is more, and tried again though no notice came.
#[test]
fn a_call_can_hold_a_stream_nobody_told_of() {
    let mut lanes = Lanes::new();
    lanes.call(ledger(1), Some(3), 'a');
    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.finished(&ledger(1), held(seconds(5)));
    assert_eq!(next(&mut lanes), Next::Nothing);
    lanes.over(&ledger(1));
    assert_eq!(next(&mut lanes), book(1, 3));

    lanes.notice(wrote(1, 7), false);
    lanes.finished(&ledger(1), held(seconds(5)));
    lanes.over(&ledger(1));
    assert_eq!(next(&mut lanes), book(1, 7));
}

/// Why: a stream whose event was given up waits for its next event, not for a
/// delay, so it takes no room here.
#[test]
fn a_parked_stream_is_forgotten_until_it_is_told_of_again() {
    let mut lanes = after(Outcome::Parked);
    assert_eq!(next(&mut lanes), Next::Nothing);
    assert!(lanes.lanes.is_empty());
    lanes.notice(wrote(1, 3), false);
    assert_eq!(next(&mut lanes), book(1, 3));
}

/// Why: the stream's next event can come while the step that gives one up still
/// runs. Dropped with the park, it would be lost, and the event given up wait
/// for the one after it.
#[test]
fn a_notice_during_the_step_that_parks_is_not_lost() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3), false);
    assert_eq!(next(&mut lanes), book(1, 3));
    lanes.notice(wrote(1, 3), false);
    lanes.finished(&ledger(1), Outcome::Parked);
    assert_eq!(next(&mut lanes), book(1, 3));
}

/// Why (C-1485, C-1158): a commit told of beside the call that hands its event
/// is nothing new to a step that gave the event up: another round of tries would
/// count one failure twice. An event past what the step let go of is new,
/// and has the failed one handed again; and one who knows of no event, and says 0, is owed a look.
#[test]
fn what_a_stopped_step_let_go_of_starts_no_other_and_a_later_event_does() {
    for (head, then) in [(3, Next::Nothing), (4, book(1, 4)), (0, book(1, 0))] {
        let mut lanes = Lanes::new();
        lanes.notice(wrote(1, 3), false);
        assert_eq!(next(&mut lanes), book(1, 3));
        lanes.notice(wrote(1, head), false);
        let error = unreachable_target();
        let let_go = 0..3;
        lanes.finished(&ledger(1), Outcome::Stopped { let_go, error });
        assert_eq!(next(&mut lanes), then);
    }
}

/// Why: a call answered by the step it waited for waits no more, and is no
/// longer counted as waiting: else the component is busy for ever. The others
/// keep their order.
#[test]
fn a_call_sifted_out_is_gone_and_the_others_keep_their_order() {
    let mut lanes = Lanes::new();
    for name in ['a', 'b', 'c'] {
        lanes.call(ledger(1), None, name);
    }
    lanes.sift(&ledger(1), |call| (call != 'b').then_some(call));
    assert_eq!(lanes.waiting(), 2);
    assert_eq!(next(&mut lanes), call(1, 'a'));
    lanes.finished(&ledger(1), ended(0));
    assert_eq!(next(&mut lanes), call(1, 'c'));
}

/// Why: an instance dropped in the middle of a book has handled nothing for
/// sure; the book is owed as before, with what came since.
#[test]
fn a_book_whose_instance_was_dropped_is_owed_again() {
    let mut lanes = Lanes::new();
    lanes.notice(wrote(1, 3), false);
    assert_eq!(next(&mut lanes), book(1, 3));
    lanes.notice(wrote(1, 4), false);
    lanes.abandoned(&ledger(1));
    assert_eq!(next(&mut lanes), book(1, 4));
}

/// Why: a call taken back must leave nothing: neither itself, nor a turn its
/// stream no longer needs, nor the stream. While an instance is stuck,
/// callers that come and give up would otherwise fill the memory.
#[test]
fn a_call_withdrawn_leaves_nothing_behind() {
    let mut lanes = Lanes::new();
    lanes.call(ledger(1), None, 'a');
    lanes.call(ledger(1), None, 'b');
    lanes.withdraw(&ledger(1), |call| *call == 'a');
    assert_eq!(next(&mut lanes), call(1, 'b'));
    lanes.finished(&ledger(1), ended(0));

    lanes.call(ledger(1), None, 'c');
    lanes.withdraw(&ledger(1), |_| true);
    lanes.withdraw(&ledger(2), |_| true);

    assert_eq!(next(&mut lanes), Next::Nothing);
    assert!(lanes.lanes.is_empty() && lanes.ready.is_empty());
}

/// Why: a call is refused by how many wait, so the count must follow every
/// way a call stops waiting, or the component is busy for ever or never.
#[test]
fn the_calls_that_wait_are_counted_until_they_start_or_leave() {
    let mut lanes = Lanes::new();
    for (root, name) in [(1, 'a'), (1, 'b'), (2, 'c')] {
        lanes.call(ledger(root), None, name);
    }
    assert_eq!(lanes.waiting(), 3);
    assert_eq!(next(&mut lanes), call(1, 'a'));
    assert_eq!(lanes.waiting(), 2);
    lanes.withdraw(&ledger(1), |call| *call == 'b');
    assert_eq!(lanes.waiting(), 1);
    assert!(lanes.is_taken(&ledger(1)) && !lanes.is_taken(&ledger(2)));
}

/// Why: a stop answers the calls it accepted, on a stream with a book owed
/// too, and starts no book, not even one whose hold is over; and it names
/// every book owed once: waiting, held, or with an instance that never came
/// back.
#[test]
fn closed_lanes_give_calls_alone_and_name_every_book_owed() {
    let mut lanes = after(held(seconds(5)));
    lanes.notice(wrote(2, 1), false);
    assert_eq!(next(&mut lanes), book(2, 1));
    lanes.notice(wrote(3, 2), false);
    lanes.call(ledger(3), None, 'a');
    lanes.call(ledger(3), None, 'b');
    lanes.notice(wrote(4, 4), false);
    lanes.close();

    assert_eq!(next(&mut lanes), call(3, 'a'));
    lanes.abandoned(&ledger(3));
    assert_eq!(next(&mut lanes), call(3, 'b'));
    lanes.abandoned(&ledger(3));
    assert_eq!(next(&mut lanes), Next::Nothing);
    lanes.over(&ledger(1));
    assert_eq!(next(&mut lanes), Next::Nothing);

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
