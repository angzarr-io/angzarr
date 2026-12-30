//! A caller that waits for the handler's answer ([`Hub::call`]), and one that
//! waits until the handler owes nothing ([`Hub::quiet`]).
//!
//! [`Hub::call`]: super::Hub::call
//! [`Hub::quiet`]: super::Hub::quiet

use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::{BoxFuture, CommitSignal, Touched};
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto::CodedError;
use futures_channel::oneshot;

use super::fixture::{event, failure, key, ledger, tell, Broker, Does, Ledger, World, UNREAD};
use super::{Called, Hub, StreamKey, Turned};
use crate::component::local_pool::Watched;
use crate::component::Deadline;

/// A call's answer, once there is one.
type Answered = Watched<Result<Called<u64>, CodedError>>;

/// A caller asks for the events below `head` of the ledger of `root`.
fn call(world: &World, hub: &Hub<Ledger>, root: u8, head: u64) -> Answered {
    let asked = hub.call(&key(root), head, Deadline::NONE);
    world.pool.spawn_watched(asked)
}

/// The handler went to `next`, and answered so.
fn went_to(next: u64) -> Called<u64> {
    Called {
        turned: Turned::To { next },
        answer: Some(next),
    }
}

fn answer(of: &Answered) -> Called<u64> {
    let answered = of.take().expect("it is answered");
    answered.expect("by the handler")
}

// ------------------------------------------------------------- the answer

/// Why: a caller that waits for its read model is told of the commit twice,
/// by its own call and by the store. The projector must see the event once,
/// and never two books of one stream side by side.
#[test]
fn a_sync_call_and_the_commits_notice_hand_an_event_once() {
    let mut world = World::new();
    let hub = world.start(2);
    let open = world.ledger.waits_on(1);
    world.disk.commit(1, 1);
    let first = call(&world, &hub, 1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 1, "one has the stream");

    drop(open);
    world.run();
    // Whichever was first handed it; the other found nothing left.
    assert_eq!(world.ledger.books_of(1), [vec![0]]);
    assert_eq!(answer(&first).turned, Turned::To { next: 1 });

    world.disk.commit(1, 1);
    let second = call(&world, &hub, 1, 2);
    world.run();
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![1]]);
    assert_eq!(answer(&second).turned, Turned::To { next: 2 });
}

/// Why: a read model behind on the stream (away while events were committed)
/// must apply what came before the caller's events first, and only then
/// answer: an answer over a gap would be of a model that never was.
#[test]
fn a_call_hands_what_came_before_its_events_first() {
    let mut world = World::one_a_call();
    world.disk.commit(1, 3);
    let hub = world.start_fed(1);
    let called = call(&world, &hub, 1, 3);
    world.run();

    assert_eq!(world.ledger.books_of(1), [vec![0], vec![1], vec![2]]);
    assert_eq!(answer(&called), went_to(3));
}

/// Why: ruling 85. A handler back after a long absence is behind on a hundred
/// streams, and a caller asks about another. It is answered after the turn in
/// hand, not after a book of each.
#[test]
fn a_call_does_not_queue_behind_the_streams_that_wait() {
    let mut world = World::new();
    let hub = world.start_fed(1);
    let open = world.ledger.waits_on(1);
    for root in 1..=101 {
        world.disk.commit(root, 1);
        // Told of one by one, for they wait in the order they are told of.
        tell(&hub, root, 1);
        world.run();
    }
    let called = call(&world, &hub, 102, 0);
    world.run();
    assert!(called.take().is_none(), "the one instance is busy");
    let _shut = world.ledger.waits_on(2);
    drop(open);
    world.run();

    assert_eq!(answer(&called).turned, Turned::To { next: 0 });
    let given: Vec<_> = (world.ledger.books().into_iter())
        .map(|(stream, _)| stream)
        .collect();
    assert_eq!(given, [ledger(1), ledger(2)], "the others still wait");
}

/// Why: the same for a stream that waits among them. The call reads it from
/// its position, so the events that waited are handled by it: before the
/// others, and once.
#[test]
fn a_call_takes_what_waited_on_its_stream_with_it() {
    let mut world = World::new();
    let hub = world.start(1);
    let open = world.ledger.waits_on(1);
    world.disk.commit(1, 1);
    world.run();
    for root in 2..=101 {
        world.disk.commit(root, 2);
    }
    let called = call(&world, &hub, 101, 2);
    world.run();
    drop(open);
    world.run();

    assert_eq!(answer(&called), went_to(2));
    assert_eq!(world.ledger.books()[1], (ledger(101), vec![0, 1]));
    assert_eq!(world.ledger.books_of(101).len(), 1, "handed once");
    assert_eq!(world.ledger.books().len(), 101, "and all the others");
}

/// Why: the events a caller asks about may be handled already. That is an
/// answer too, with nothing of the business code's to give, and must not have
/// it handed them again.
#[test]
fn a_call_about_events_already_handled_hands_nothing() {
    let mut world = World::new();
    let hub = world.start(1);
    world.disk.commit(1, 2);
    world.run();
    let called = call(&world, &hub, 1, 2);
    world.run();

    assert_eq!(world.ledger.books_of(1), [vec![0, 1]]);
    let covered = Called {
        turned: Turned::To { next: 2 },
        answer: None,
    };
    assert_eq!(answer(&called), covered);
}

/// Why: a stream the handler does not read has no turn: a call about it has to
/// say so, not wait.
#[test]
fn a_call_about_a_stream_the_handler_does_not_read_is_answered_at_once() {
    let mut world = World::new();
    let hub = world.start(1);
    let mut stream = ledger(1);
    stream.aggregate = UNREAD.to_string();
    let stream = StreamKey::try_from(&stream).expect("a stream");
    let called = (world.pool).spawn_watched(hub.call(&stream, 1, Deadline::NONE));
    world.run();
    assert_eq!(answer(&called).turned, Turned::Unread);
}

// ------------------------------------- what else its stream was told of

/// Why (MANAGE-BACKFILL-001): a call for less than its stream was told of says
/// nothing of the rest. Its event is handled meanwhile, so it takes the turn that the
/// next one was waiting for. Forgotten with the call, an event that was committed and
/// told of would wait for the stream's next one, with no letter and no alert.
#[test]
fn a_call_leaves_the_event_a_commit_told_of_owed() {
    let mut world = World::new();
    let hub = world.start(1);
    let open = world.ledger.waits_on(1);
    for _ in 0..2 {
        world.disk.commit(1, 1);
        world.run();
    }
    let called = call(&world, &hub, 1, 1);
    world.run();
    drop(open);
    world.run();
    let nothing_more = Called {
        turned: Turned::To { next: 1 },
        answer: None,
    };
    assert_eq!(answer(&called), nothing_more, "it asked for no more");
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![1]]);
}

/// Why: the store can lag behind the feed that told of an event. A call that
/// handles all the store shows has not seen what the message told of: the
/// stream is still owed that, and is tried for it with no further message.
#[test]
fn a_call_leaves_the_event_a_message_told_of_owed() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(2);
    world.disk.commit(2, 1);
    broker.publish(2, 0);
    world.run();
    world.disk.commit(1, 1);
    broker.publish_whole(1, 0);
    broker.publish(1, 1);
    let called = call(&world, &hub, 1, 1);
    world.run();
    drop(gate);
    world.run();
    assert_eq!(answer(&called), went_to(1));
    world.disk.commit(1, 1);
    world.pass(Duration::from_secs(1));
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1]);
    broker.send_again();
    world.run();
    assert_eq!(broker.unanswered(), []);
}

/// Why: a call for events already handled has learned nothing of the failure
/// its stream is held for. Were it to end the hold, a host that asks again and
/// again would send every time at a target that is away.
#[test]
fn a_call_for_what_is_handled_leaves_a_hold_as_it_was() {
    let mut world = World::new();
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    for _ in 0..2 {
        world.ledger.next_on(1, Does::Away("busy"));
    }
    world.disk.commit(1, 1);
    world.run();

    let called = call(&world, &hub, 1, 1);
    world.run();
    assert_eq!(answer(&called).turned, Turned::To { next: 1 });
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![1]], "still held");

    world.pass(Duration::from_secs(1));
    let failures: Vec<u32> = (world.ledger.held().iter())
        .map(|(_, _, failures)| *failures)
        .collect();
    assert_eq!(failures, [1, 2], "and its failures are counted on");
    world.pass(Duration::from_secs(2));
    assert_eq!(world.disk.position(1), 2);
}

/// Why (C-1159): events were recorded behind one that was given up, each handed
/// it again, and nothing but its letter says that they are owed. A resent
/// command asks for the first alone. Its handling takes the letter away: were
/// the others not handled for it, nobody would ever know of them.
#[test]
fn a_call_that_clears_a_letter_leaves_nothing_behind_it() {
    let mut world = World::one_a_call();
    let hub = world.start(1);
    for _ in 0..3 {
        world.ledger.next_on(1, Does::GivesUp("bad-event"));
        world.disk.commit(1, 1);
        world.run();
    }
    assert_eq!(world.disk.letter(1).map(|letter| letter.failures), Some(3));

    let resent = call(&world, &hub, 1, 1);
    world.run();

    assert_eq!(answer(&resent), went_to(1));
    let handled = &world.ledger.books_of(1)[3..];
    assert_eq!(handled, [vec![0], vec![1], vec![2]]);
    assert_eq!(world.disk.letter(1), None);
}

/// Why: a call can be the only one to tell of events: a resent command, after a
/// crash. Held for a failure, its stream is owed what the call asked for, and
/// not its first event alone: the rest would wait for the stream's next one.
#[test]
fn a_stream_held_by_a_call_is_owed_all_it_asked_for() {
    let mut world = World::one_a_call();
    world.disk.commit(1, 3);
    let hub = world.start(1);
    world.ledger.next_on(1, Does::Away("busy"));
    let failed = call(&world, &hub, 1, 3);
    world.run();
    assert_eq!(answer(&failed).turned, Turned::Away(failure("busy")));

    world.pass(Duration::from_secs(1));

    assert_eq!(world.disk.position(1), 3);
}

/// Why (C-2482): who asks for many streams goes on past one that waits for what it
/// alone needs, and stops where nothing can be handled. The hub holds the one as the
/// other, and says which it was.
// @spec BUS-AWAY-001
#[test]
fn a_call_is_told_whether_only_its_own_stream_waits() {
    let mut world = World::new();
    world.disk.commit(1, 1);
    let hub = world.start(1);
    world.ledger.next_on(1, Does::NeedAway("target-away"));
    let failed = call(&world, &hub, 1, 1);
    world.run();
    let turned = answer(&failed).turned;
    assert_eq!(turned, Turned::NeedAway(failure("target-away")));
    let held = (Some(0), "target-away".to_string(), 1);
    assert_eq!(world.ledger.held(), [held]);

    world.pass(Duration::from_secs(1));

    assert_eq!(world.disk.position(1), 1, "with no further call");
}

/// Why: the same, where it is the handler's position that cannot be read.
#[test]
fn a_stream_whose_position_a_call_cannot_read_is_owed_all_it_asked_for() {
    let mut world = World::one_a_call();
    world.disk.commit(1, 3);
    let hub = world.start(1);
    world.disk.hide_positions(1);
    let failed = call(&world, &hub, 1, 3);
    world.run();
    assert!(matches!(answer(&failed).turned, Turned::Away(_)));

    world.pass(Duration::from_secs(1));

    assert_eq!(world.disk.position(1), 3);
}

// ------------------------------------------------------ held and paused

/// Why: a caller must not sit out the delay of a failure that is over. It is
/// tried at once, and what turns out is the caller's answer and the stream's:
/// an attempt of its own, counted on after those before it.
#[test]
fn a_call_on_a_held_stream_is_tried_at_once() {
    let mut world = World::new();
    let hub = world.start(1);
    world.ledger.next_on(1, Does::Away("busy"));
    world.ledger.next_on(1, Does::Away("still-busy"));
    world.disk.commit(1, 1);
    world.run();

    let failed = call(&world, &hub, 1, 1);
    world.run();
    assert_eq!(
        answer(&failed).turned,
        Turned::Away(failure("still-busy")),
        "that attempt's failure is the call's"
    );
    let failures: Vec<u32> = (world.ledger.held().iter())
        .map(|(_, _, failures)| *failures)
        .collect();
    assert_eq!(failures, [1, 2]);
    let well = call(&world, &hub, 1, 1);
    world.run();
    // No time has passed.
    assert_eq!(answer(&well), went_to(1));
    assert_eq!(world.disk.position(1), 1);
}

/// Why: an event that was given up is tried again when its stream is asked
/// for, and its caller hears what that try came to; and a suspended stream
/// waits for a person, for days: its caller is told at once.
#[test]
fn a_call_on_a_stream_given_up_or_suspended_is_answered_at_once() {
    let mut world = World::new();
    let hub = world.start(1);
    for _ in 0..2 {
        world.ledger.next_on(1, Does::GivesUp("bad-event"));
    }
    world.disk.commit(1, 1);
    world.run();
    let again = call(&world, &hub, 1, 1);
    world.run();
    let stopped = Turned::Stopped(failure("bad-event"));
    assert_eq!(answer(&again).turned, stopped);
    assert_eq!(world.disk.letter(1).map(|letter| letter.failures), Some(2));

    world.ledger.pause(1, true);
    let paused = call(&world, &hub, 1, 1);
    world.run();
    assert_eq!(answer(&paused).turned, Turned::Paused);
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![0]]);
}

/// Why (C-1485): a caller's commit tells the hub of the event its call asks
/// about, and one of the two has the stream's turn. An event given up in it has
/// had its round of tries: a second for the other counts it twice and alerts
/// twice. Both callers hear what the one turn came to, the one that has the
/// turn and those that wait for it.
#[test]
fn an_event_given_up_has_one_round_whoever_asked_for_it() {
    // By the call, its commit's notice coming beside it: the caller asks at
    // once, before the hub has heard of its commit.
    let mut world = World::new();
    let hub = world.start(1);
    world.ledger.next_on(1, Does::GivesUp("bad-event"));
    world.disk.commit(1, 1);
    let mut first = hub.call(&key(1), 1, Deadline::NONE);
    assert!(at_once(&mut first).is_none());
    world.run();
    one_round(&world);
    let heard = at_once(&mut first).expect("it is answered");
    assert_eq!(heard.expect("by the handler").turned, stopped());

    // By the notice, a call coming during its turn.
    let mut world = World::new();
    let hub = world.start(1);
    let (open, gate) = futures_channel::oneshot::channel();
    (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
    world.disk.commit(1, 1);
    world.run();
    let during = call(&world, &hub, 1, 1);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    one_round(&world);
    assert_eq!(answer(&during).turned, stopped());
}

/// What `future` answers now, if it does.
fn at_once<T>(future: &mut BoxFuture<'_, T>) -> Option<T> {
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(answer) => Some(answer),
        Poll::Pending => None,
    }
}

/// Why: a caller's own event is handled, and a later one of its stream, which
/// is another's, fails in the turn it waits for. Told of that failure, it takes
/// its read model for stale and sends its command again; an operator asks again
/// for a dead letter that is gone. Who asked for the later one hears of it.
#[test]
fn a_later_events_failure_is_not_told_to_who_asked_for_less() {
    let mut world = World::one_a_call();
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    let (open, gate) = futures_channel::oneshot::channel();
    (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
    world.disk.commit(1, 1);
    world.run();
    let mine = call(&world, &hub, 1, 1);
    let theirs = call(&world, &hub, 1, 2);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    assert_eq!(answer(&mine).turned, Turned::To { next: 1 });
    assert_eq!(answer(&theirs).turned, stopped());

    // The same where what the later one needs is away, and in a suspension.
    let mut world = World::one_a_call();
    let hub = world.start(1);
    world.disk.commit(1, 1);
    world.run();
    for _ in 0..2 {
        world.ledger.next_on(1, Does::Away("busy"));
    }
    world.disk.commit(1, 1);
    world.run();
    assert_eq!(world.called(&hub, 1, 1), Turned::To { next: 1 });
    assert_eq!(world.called(&hub, 1, 2), Turned::Away(failure("busy")));

    world.ledger.pause(1, true);
    assert_eq!(world.called(&hub, 1, 1), Turned::To { next: 1 });
    assert_eq!(world.called(&hub, 1, 2), Turned::Paused);
}

/// How a turn ends that gives the event up.
fn stopped() -> Turned {
    Turned::Stopped(failure("bad-event"))
}

/// The one event of ledger 1 was handed once, and counted once.
fn one_round(world: &World) {
    assert_eq!(world.ledger.books_of(1), [vec![0]]);
    assert_eq!(world.disk.letter(1).map(|letter| letter.failures), Some(1));
}

/// Why (C-1158): a call about an event recorded once the letter's write has begun
/// is about the stream's next event. The failed event is handed again for it, and
/// the call hears of that, not of the turn before.
#[test]
fn a_call_about_an_event_the_turn_did_not_see_has_a_turn_of_its_own() {
    let mut world = World::new();
    let hub = world.start(1);
    let (open, gate) = futures_channel::oneshot::channel();
    (world.ledger).next_on(1, Does::GivesUpInTheWrite(gate, "bad-event"));
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(1, 1);
    let later = call(&world, &hub, 1, 2);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![0, 1]]);
    assert_eq!(answer(&later), went_to(2));
}

/// A handler at the event 5, which it is trying; it fails once it is let go
/// on, and would again. The event 6 is there too, and known.
fn trying(
    does: fn(oneshot::Receiver<()>, &'static str) -> Does,
) -> (World, Hub<Ledger>, oneshot::Sender<()>) {
    let mut world = World::one_a_call();
    let (open, gate) = oneshot::channel();
    world.ledger.next_on(1, does(gate, "bad-event"));
    world.disk.commit(1, 5);
    world.disk.put(1, 5);
    let hub = world.start(1);
    world.disk.commit(1, 2);
    world.run();
    assert_eq!(world.ledger.books_of(1), [[5]]);
    (world, hub, open)
}

/// Why (C-2296, C-1485): somebody asks for an event while it is tried, and the
/// tries are over before the hub has heard him. He asked during the tries all the
/// same: their failure is his answer, and he starts no second round.
#[test]
fn who_asked_during_the_tries_is_answered_by_them_however_late_he_is_heard() {
    let (mut world, hub, open) = trying(Does::WaitsAndGivesUp);
    world.ledger.next_on(1, Does::GivesUp("bad-event"));
    let mut called = hub.call(&key(1), 6, Deadline::NONE);
    assert!(at_once(&mut called).is_none());
    open.send(()).expect("it waits");
    world.run();
    let called = at_once(&mut called).expect("answered");
    assert_eq!(called.expect("by the step").turned, stopped());
    assert_eq!(world.ledger.books_of(1), [[5]], "one round");
}

/// Why (C-1158): an event recorded once the letter's write has begun is the
/// stream's next, and has the failed one tried again. Who asks for it hears what
/// came of his event; told of the failure, he would
/// have an event taken for failed that is being handled. One who names a head past
/// the stream's hears of the next turn's failure: no other comes.
#[test]
fn who_asks_for_an_event_after_the_failure_hears_of_that_event() {
    for (head, heard) in [(8, Turned::To { next: 8 }), (u64::MAX, stopped())] {
        let (mut world, hub, open) = trying(Does::GivesUpInTheWrite);
        if head == u64::MAX {
            world.ledger.next_on(1, Does::GivesUp("bad-event"));
        }
        world.disk.commit(1, 1);
        let called = call(&world, &hub, 1, head);
        world.run();
        open.send(()).expect("it waits");
        world.run();
        assert_eq!(answer(&called).turned, heard);
        assert_eq!(world.ledger.books_of(1)[..2], [[5], [5]]);
    }
}

// ------------------------------------------------- a caller that leaves

/// Why: a caller that leaves cuts its step short, and with it nothing else:
/// nothing is written, a message that came meanwhile waits on, and the stream
/// is tried again when its hold is over.
#[test]
fn a_caller_that_leaves_before_the_write_leaves_the_stream_as_it_was() {
    let mut world = World::new();
    let hub = world.start_fed(1);
    let broker = Broker::new(&world.disk);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Away("busy"));
    world.disk.commit(1, 1);
    broker.publish(1, 0);
    world.run();

    let _shut = world.ledger.waits_on(1);
    let late = hub.call(&key(1), 1, Deadline::within(Duration::from_millis(500)));
    let late = world.pool.spawn_watched(late);
    world.run();
    world.disk.commit(1, 1);
    broker.publish(1, 1);
    world.run();
    world.pass(Duration::from_millis(500));

    let passed = late.take().expect("it is answered").expect_err("too late");
    assert_eq!(passed.key, AngzarrReason::DeadlinePassed.as_str_name());
    assert_eq!(world.disk.faulty.attempts(), 0);
    assert_eq!(broker.unanswered(), [0, 1], "nothing is saved");
    broker.send_again();
    world.pass(Duration::from_millis(500));
    assert_eq!(world.disk.position(1), 2, "the hold was over");
    assert_eq!(broker.unanswered(), []);
}

/// Why: a call can be the only one to tell of its events: a resent command,
/// after a crash. A caller whose deadline passed, or whose step panicked, has
/// told of them all the same. Forgotten with it, they would wait for the
/// stream's next event.
#[test]
fn what_a_cut_call_asked_for_is_owed_though_nobody_else_told_of_it() {
    for panics in [false, true] {
        let mut world = World::one_a_call();
        world.disk.commit(1, 3);
        let hub = world.start(1);
        let shut = (!panics).then(|| world.ledger.waits_on(1));
        if panics {
            world.disk.panic_at_a_position();
        }
        let late = hub.call(&key(1), 3, Deadline::within(Duration::from_secs(1)));
        let late = world.pool.spawn_watched(late);
        world.run();
        world.pass(Duration::from_secs(1));
        assert!(late.take().expect("it is answered").is_err());
        drop(shut);
        world.pass(Duration::from_secs(1));
        assert_eq!(world.disk.position(1), 3, "panics: {panics}");
    }
}

/// Why: a write cut short may have landed or not, and nobody would know. Once
/// it has begun, a caller that leaves changes nothing.
#[test]
fn a_caller_that_leaves_during_the_write_does_not_stop_it() {
    let mut world = World::new();
    let hub = world.start_fed(1);
    world.disk.commit(1, 1);
    let (open, gate) = futures_channel::oneshot::channel();
    world.ledger.next_on(1, Does::WaitsInTheWrite(gate));
    let late = hub.call(&key(1), 1, Deadline::within(Duration::from_secs(1)));
    let late = world.pool.spawn_watched(late);
    world.run();
    world.pass(Duration::from_secs(1));
    assert!(late.take().expect("it is answered").is_err());

    open.send(()).expect("the step still runs");
    world.run();
    assert_eq!(world.disk.position(1), 1);
}

// ------------------------------------------------- an operator's backfill

/// Why (C-2293): a person has a long stream caught up an event at a time, and
/// leaves. Read on to the store's end, a handler that sends would do so for a
/// thousand events after nobody wants it. The event in hand is finished, for
/// nobody can take back what it began.
#[test]
fn a_backfill_ends_with_its_operator_after_the_event_in_hand() {
    // One that takes books is given its events one by one here as well.
    for mut world in [World::one_a_call(), World::new()] {
        let hub = world.start_fed(1);
        world.disk.commit(1, 4);
        let open = world.ledger.waits_on(1);
        let mut leaves = hub.backfill(&key(1), 0);
        assert!(at_once(&mut leaves).is_none());
        world.run();
        // Another who asks for the same event while it is handled.
        let same = world.pool.spawn_watched(hub.backfill(&key(1), 0));
        drop(leaves);
        world.run();
        drop(open);
        world.run();
        assert_eq!(world.ledger.books_of(1), [vec![0]]);
        assert_eq!(world.disk.position(1), 1, "it counts as handled");
        assert_eq!(answer(&same).turned, Turned::To { next: 1 });

        for (sequence, next) in [(1, 2), (2, 3)] {
            let more = world.finish(hub.backfill(&key(1), sequence));
            assert_eq!(more.map(|called| called.turned), Ok(Turned::To { next }));
        }
        assert_eq!(world.ledger.books_of(1), [vec![0], vec![1], vec![2]]);
    }
}

/// Why: a call is one event of the handler's, wherever that is. One that ran on
/// to an event far ahead would go on for nobody once its operator has left, and
/// a stop would wait for it.
#[test]
fn a_backfill_hands_one_event_however_far_the_one_asked_for() {
    let mut world = World::one_a_call();
    let hub = world.start_fed(1);
    world.disk.commit(1, 4);
    let went = world.finish(hub.backfill(&key(1), 3));
    assert_eq!(went.map(|called| called.turned), Ok(Turned::To { next: 1 }));
    let open = world.ledger.waits_on(1);
    let mut leaves = hub.backfill(&key(1), 3);
    assert!(at_once(&mut leaves).is_none());
    world.run();
    drop(leaves);
    drop(open);
    world.run();
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![1]]);
}

/// Why: the bound is the operator's own. A commit, or whoever else tells of the
/// stream while he waits, before or after, has it handled to its end.
#[test]
fn a_backfill_bounds_nobody_else() {
    for before in [true, false] {
        let mut world = World::one_a_call();
        let hub = world.start_fed(1);
        let shut = world.ledger.waits_on(2);
        world.disk.commit(2, 1);
        tell(&hub, 2, 1);
        world.run();
        world.disk.commit(1, 3);
        if before {
            tell(&hub, 1, 1);
        }
        let open = world.ledger.waits_on(1);
        let asked = world.pool.spawn_watched(hub.backfill(&key(1), 0));
        world.run();
        drop(shut);
        world.run();
        if !before {
            tell(&hub, 1, 1);
        }
        world.run();
        drop(open);
        world.run();
        assert_eq!(answer(&asked).turned, Turned::To { next: 1 });
        assert_eq!(world.ledger.books_of(1), [vec![0], vec![1], vec![2]]);
    }
}

/// Why: an operator whose handler needs what is away hears so, and asks again.
/// Tried again by itself, the stream would be handled to its end for nobody.
#[test]
fn a_backfill_that_finds_what_it_needs_away_leaves_nothing_owed() {
    let mut world = World::one_a_call();
    let hub = world.start_fed(1);
    world.disk.commit(1, 2);
    world.ledger.next_on(1, Does::Away("busy"));
    let failed = world.pool.spawn_watched(hub.backfill(&key(1), 0));
    world.run();
    assert_eq!(answer(&failed).turned, Turned::Away(failure("busy")));
    let busy = (Some(0), "busy".to_string(), 1);
    assert_eq!(world.ledger.held(), [busy], "the host hears of it too");
    world.pass(Duration::from_secs(100));
    assert_eq!(world.ledger.books_of(1), [vec![0]]);
}

/// Why: where a commit told of the stream as well, it is still owed, and the
/// target is as much away for it: it waits the delay, and does not send at once
/// after the operator did.
#[test]
fn a_backfill_that_finds_what_it_needs_away_holds_what_others_are_owed() {
    let mut world = World::one_a_call();
    let hub = world.start(1);
    let shut = world.ledger.waits_on(2);
    world.disk.commit(2, 1);
    world.run();
    world.ledger.next_on(1, Does::Away("busy"));
    world.disk.commit(1, 2);
    let failed = world.pool.spawn_watched(hub.backfill(&key(1), 0));
    world.run();
    drop(shut);
    world.run();
    assert_eq!(answer(&failed).turned, Turned::Away(failure("busy")));
    assert_eq!(world.ledger.books_of(1), [vec![0]]);
    // Its delay is the longer for it, which the host could not explain.
    let busy = (Some(0), "busy".to_string(), 1);
    assert_eq!(world.ledger.held(), [busy], "the host hears of it");
    world.pass(Duration::from_secs(1));
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![0], vec![1]]);
}

// ------------------------------------------------- a dead letter put back

/// A handler that gave the first of a stream's `events` up, its dead letter kept and
/// the others let go; and what tells its hub of more.
fn given_up(world: &mut World, events: u64) -> (Hub<Ledger>, CommitSignal) {
    let told = CommitSignal::new();
    let hub = world.start_with(1, told.follow(), &world.disk);
    world.ledger.next_on(1, Does::GivesUp("bad-event"));
    world.disk.commit(1, events);
    told.wrote(&[Touched::at(key(1).cover().clone(), events)]);
    world.run();
    assert!(world.disk.letter(1).is_some());
    assert_eq!(world.disk.position(1), 0);
    (hub, told)
}

/// The books that the handler was given since its event was given up.
fn since(world: &World) -> Vec<Vec<u64>> {
    world.ledger.books_of(1).split_off(1)
}

/// Why (C-1159, ruling 587): with the dead letter gone nothing shows that anything
/// waits behind it. The rest comes in turns of its own: were it part of the call, an
/// operator would wait for a thousand events to hear of his one, and an operator who
/// left would leave them behind.
#[test]
fn an_event_put_back_has_the_stream_go_on_to_its_end_whoever_waits() {
    for leaves in [false, true] {
        for mut world in [World::one_a_call(), World::new()] {
            let (hub, _told) = given_up(&mut world, 4);
            let open = world.ledger.waits_on(1);
            let mut asked = hub.put_back(&key(1), 0);
            assert!(at_once(&mut asked).is_none());
            world.run();
            let asked = (!leaves).then(|| world.pool.spawn_watched(asked));
            drop(open);
            world.run();
            if let Some(asked) = asked {
                assert_eq!(answer(&asked).turned, Turned::To { next: 1 }, "of its own");
            }
            let books = since(&world);
            assert_eq!(books[0], [0], "it alone");
            assert_eq!(books.concat(), [0, 1, 2, 3]);
            assert_eq!(world.disk.position(1), 4);
            assert_eq!(world.disk.letter(1), None);
        }
    }
}

/// Why: the dead letter's event may wait in memory as well, its message sent a second
/// time. Given from there, nobody would have asked the store how far the stream
/// goes.
#[test]
fn an_event_put_back_that_waits_in_memory_too_has_the_stream_go_on() {
    let mut world = World::one_a_call();
    let (hub, told) = given_up(&mut world, 3);
    let shut = world.ledger.waits_on(2);
    world.disk.commit(2, 1);
    told.wrote(&[Touched::at(key(2).cover().clone(), 1)]);
    world.run();
    told.wrote(&[Touched::wrote(key(1).cover().clone(), &[event(0)])]);
    let asked = world.pool.spawn_watched(hub.put_back(&key(1), 0));
    // Both wait: the call goes before the message.
    world.run();
    drop(shut);
    world.run();
    assert_eq!(answer(&asked).turned, Turned::To { next: 1 });
    assert_eq!(since(&world), [[0], [1], [2]]);
}

/// Why (C-2310, ruling 587): what follows is ordinary work. One that fails is a dead
/// letter of its own, and is not tried again and again for an operator who asked
/// about another event and heard that it is handled.
#[test]
fn an_event_that_fails_behind_one_put_back_is_let_go_as_any() {
    let mut world = World::one_a_call();
    let (hub, _told) = given_up(&mut world, 3);
    world.ledger.next_on(1, Does::StopsAt(1));
    world.ledger.next_on(1, Does::GivesUp("bad-event"));
    let asked = world.pool.spawn_watched(hub.put_back(&key(1), 0));
    world.run();
    assert_eq!(answer(&asked).turned, Turned::To { next: 1 });
    world.pass(Duration::from_secs(1_000));
    assert_eq!(since(&world), [[0], [1]]);
    assert_eq!(world.disk.position(1), 1);
    assert!(world.disk.letter(1).is_some());
}

/// Why (ruling 587): two operators, or one of them and its age, put one dead letter back
/// at once. The second finds its event handled by the first, and must neither have
/// it handled twice nor what follows it.
#[test]
fn an_event_put_back_twice_is_handled_once_with_what_follows() {
    let mut world = World::one_a_call();
    let (hub, _told) = given_up(&mut world, 3);
    let asked = [0, 0].map(|event| world.pool.spawn_watched(hub.put_back(&key(1), event)));
    world.run();
    for asked in &asked {
        assert!(matches!(answer(asked).turned, Turned::To { next } if next >= 1));
    }
    assert_eq!(since(&world), [[0], [1], [2]]);
    assert_eq!(world.disk.position(1), 3);
}

/// Why (C-1905): a handler is suspended while its stream goes on behind the event put
/// back. It is given nothing more until somebody resumes it.
#[test]
fn a_suspended_handler_is_given_nothing_behind_an_event_put_back() {
    let mut world = World::one_a_call();
    let (hub, _told) = given_up(&mut world, 3);
    let open = world.ledger.waits_on(1);
    let asked = world.pool.spawn_watched(hub.put_back(&key(1), 0));
    world.run();
    world.ledger.pause(1, true);
    drop(open);
    world.run();
    assert_eq!(answer(&asked).turned, Turned::To { next: 1 });
    let again = world.pool.spawn_watched(hub.put_back(&key(1), 1));
    world.pass(Duration::from_secs(1_000));
    assert_eq!(answer(&again).turned, Turned::Paused);
    assert_eq!(since(&world), [[0]]);
}

/// Why: one that is put back and not handled moves nothing, so nothing follows it,
/// and it is not tried again by itself: the dead letter is still there to be put back.
#[test]
fn an_event_put_back_that_is_not_handled_leaves_nothing_owed() {
    for how in [Does::GivesUp("bad-event"), Does::Away("busy")] {
        let mut world = World::one_a_call();
        let (hub, _told) = given_up(&mut world, 3);
        world.ledger.next_on(1, how);
        let asked = world.pool.spawn_watched(hub.put_back(&key(1), 0));
        world.run();
        assert!(!matches!(answer(&asked).turned, Turned::To { .. }));
        world.pass(Duration::from_secs(1_000));
        assert_eq!(since(&world), [[0]]);
    }
}

/// Why (C-2438, MANAGE-REPLAY-001): the dead letter can be read as soon as it is written,
/// a moment before the turn that wrote it has ended, and a turn that has it tried again
/// may be under way for long. Its failure is of a try that began before the operator
/// asked: told of it, he would take what he has mended for not mended, nothing having been
/// tried.
#[test]
fn an_event_put_back_while_a_turn_gives_it_up_is_tried_once_more() {
    let mut world = World::one_a_call();
    let hub = world.start(1);
    let (open, gate) = futures_channel::oneshot::channel();
    (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
    world.disk.commit(1, 2);
    tell(&hub, 1, 2);
    world.run();
    let asked = world.pool.spawn_watched(hub.put_back(&key(1), 0));
    world.run();
    open.send(()).expect("it waits");
    world.run();
    assert_eq!(answer(&asked).turned, Turned::To { next: 1 });
    assert_eq!(world.ledger.books_of(1), [vec![0], vec![0], vec![1]]);
    assert_eq!(world.disk.letter(1), None);
}

/// A handler that went on past the second of the three events of a stream, which it
/// had failed on.
fn left_behind(world: &mut World) -> Hub<Ledger> {
    let hub = world.start(1);
    world.disk.commit(1, 3);
    tell(&hub, 1, 3);
    world.run();
    world.ledger.leaves(1, 1);
    hub
}

/// Why (C-2504): the event stands behind the handler's position, so the stream's turn
/// would find nothing to give. It is given alone: what follows it was handled.
#[test]
fn an_event_left_behind_is_given_alone_when_it_is_put_back() {
    let mut world = World::one_a_call();
    let hub = left_behind(&mut world);
    let before = world.ledger.books_of(1).len();
    let asked = world.pool.spawn_watched(hub.put_back(&key(1), 1));
    world.run();
    assert_eq!(answer(&asked), went_to(2));
    let again = world.pool.spawn_watched(hub.put_back(&key(1), 1));
    world.run();
    assert_eq!(answer(&again).answer, None, "it left none behind any more");
    world.pass(Duration::from_secs(1_000));
    assert_eq!(world.ledger.books_of(1)[before..], [[1]]);
    assert_eq!(world.disk.position(1), 3);
}

/// Why (BUS-STUCK-008): such an event holds nothing up, neither where it fails again nor
/// where what it needs is away: the stream's next event is given as any.
#[test]
fn an_event_left_behind_that_fails_again_holds_nothing() {
    for how in [Does::Away("busy"), Does::NeedAway("busy"), Does::Panics] {
        let mut world = World::one_a_call();
        let hub = left_behind(&mut world);
        let before = world.ledger.books_of(1).len();
        world.ledger.next_on(1, how);
        let asked = world.pool.spawn_watched(hub.put_back(&key(1), 1));
        world.run();
        let turned = answer(&asked).turned;
        assert!(!matches!(turned, Turned::To { .. }), "{turned:?}");
        world.disk.commit(1, 1);
        tell(&hub, 1, 4);
        world.run();
        assert_eq!(world.ledger.books_of(1)[before..], [[1], [3]]);
        assert_eq!(world.disk.position(1), 4);
        assert_eq!(world.ledger.held(), [], "nobody is told that it waits");
    }
}

/// Why (C-1905): a suspended handler is given nothing, by an operator neither.
#[test]
fn a_suspended_handler_is_not_given_the_event_it_left_behind() {
    let mut world = World::one_a_call();
    let hub = left_behind(&mut world);
    let before = world.ledger.books_of(1).len();
    world.ledger.pause(1, true);
    let asked = world.pool.spawn_watched(hub.put_back(&key(1), 1));
    world.run();
    assert_eq!(answer(&asked).turned, Turned::Paused);
    assert_eq!(world.ledger.books_of(1).len(), before);
}

/// Why: the stream may be deleted before the event is put back. There is nothing to
/// give, and the delete in its place is not that event.
#[test]
fn an_event_left_behind_that_was_deleted_is_not_given() {
    let mut world = World::one_a_call();
    let hub = left_behind(&mut world);
    world.disk.delete(1);
    tell(&hub, 1, 4);
    world.run();
    let before = world.ledger.books_of(1).len();
    let asked = world.pool.spawn_watched(hub.put_back(&key(1), 1));
    world.run();
    assert_eq!(answer(&asked).answer, None);
    assert_eq!(world.ledger.books_of(1).len(), before);
}

// ------------------------------------------------------------------ quiet

/// Why: a stop hands out what is pending first, a held event on its usual
/// delay. It has to know when nothing is left, held streams among it.
#[test]
fn a_hub_is_quiet_once_nothing_waits_runs_or_is_held() {
    let mut world = World::new();
    let hub = world.start(1);
    let before = world.finish(hub.quiet());

    world.ledger.next_on(1, Does::Away("busy"));
    let open = world.ledger.waits_on(2);
    world.disk.commit(1, 1);
    world.disk.commit(2, 1);
    let quiet = world.pool.spawn_watched(hub.quiet());
    world.run();
    drop(open);
    world.run();
    assert!(quiet.take().is_none(), "one is held");
    world.pass(Duration::from_secs(1));
    let after = quiet.take().expect("the retry handled it");
    assert!(after > before, "it has done something since");
    assert_eq!(world.finish(hub.quiet()), after, "and nothing since then");
}

/// Why: what a handler causes is another's to do. A caller that asks several
/// hubs in turn sees by the numbers whether one of them ran after it was
/// asked.
#[test]
fn a_hub_that_ran_since_it_was_asked_answers_another_number() {
    let mut world = World::new();
    let hub = world.start(1);
    let before = world.finish(hub.quiet());
    world.disk.commit(1, 1);
    assert!(world.finish(hub.quiet()) > before);
    assert_eq!(
        world.ledger.books_of(1),
        [vec![0]],
        "handed before it answered"
    );
}
