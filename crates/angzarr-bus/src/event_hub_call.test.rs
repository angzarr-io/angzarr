//! A caller that waits for the handler's answer ([`Hub::call`]), and one that
//! waits until the handler owes nothing ([`Hub::quiet`]).
//!
//! [`Hub::call`]: super::Hub::call
//! [`Hub::quiet`]: super::Hub::quiet

use std::time::Duration;

use angzarr_ports::{Position, Waiting};
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto::CodedError;

use super::fixture::{failure, key, ledger, Broker, Does, Ledger, World, UNREAD};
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
        drop(hub.tell(&key(root), 1));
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

// ------------------------------------------------------ held and paused

/// Why: a caller must not sit out the delay of a failure that is over. It is
/// tried at once, and what turns out is the caller's answer and the stream's.
#[test]
fn a_call_on_a_held_stream_is_tried_at_once() {
    let mut world = World::new();
    let hub = world.start(1);
    world.ledger.next_on(1, Does::Fails("busy"));
    world.ledger.next_on(1, Does::Fails("still-busy"));
    world.disk.commit(1, 1);
    world.run();

    let failed = call(&world, &hub, 1, 1);
    world.run();
    assert_eq!(
        answer(&failed).turned,
        Turned::Held(failure("still-busy")),
        "that attempt's failure is the call's"
    );
    let well = call(&world, &hub, 1, 1);
    world.run();
    assert_eq!(answer(&well), went_to(1));
    // No time has passed: each call was an attempt of its own.
    assert_eq!(world.ledger.attempts(), [0, 1, 2]);
    assert_eq!(world.disk.position(1).waiting, None, "nothing is owed");
}

/// Why: a letter that parks the stream waits for a person. A caller that
/// waited with it would wait for days; it is told at once.
#[test]
fn a_call_on_a_parked_stream_fails_at_once() {
    let mut world = World::new();
    let hub = world.start(1);
    world.ledger.next_on(1, Does::Parks("bad-event"));
    world.disk.commit(1, 1);
    world.run();

    let called = call(&world, &hub, 1, 1);
    world.run();
    assert_eq!(answer(&called).turned, Turned::Paused);
    assert_eq!(world.ledger.books_of(1), [vec![0]], "handed once, before");
}

// ------------------------------------------------- a caller that leaves

/// Why: a caller that leaves cuts its step short, and with it nothing else:
/// the mark that stood stands, a message that came meanwhile is under it, and
/// the stream is tried again when its hold is over.
#[test]
fn a_caller_that_leaves_before_the_write_leaves_the_stream_as_it_was() {
    let mut world = World::new();
    let hub = world.start_fed(1);
    let broker = Broker::new(&world.disk);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Fails("busy"));
    world.disk.commit(1, 1);
    broker.publish(1, 0);
    world.run();
    let marked = world.disk.position(1);
    assert_eq!(marked.waiting, Some(Waiting::Failed("busy".to_string())));

    let _shut = world.ledger.waits_on(1);
    let late = hub.call(&key(1), 1, Deadline::within(Duration::from_millis(500)));
    let late = world.pool.spawn_watched(late);
    world.run();
    world.disk.commit(1, 1);
    broker.publish(1, 1);
    world.run();
    assert_eq!(broker.unanswered(), [1], "the turn may remove the mark");
    world.pass(Duration::from_millis(500));

    let passed = late.take().expect("it is answered").expect_err("too late");
    assert_eq!(passed.key, AngzarrReason::DeadlinePassed.as_str_name());
    assert_eq!(world.disk.position(1), marked);
    assert!(broker.unanswered().is_empty(), "it is under the mark");
    world.pass(Duration::from_millis(500));
    assert_eq!(world.disk.position(1).next, 2, "the hold was over");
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
    let handled = Position {
        next: 1,
        waiting: None,
    };
    assert_eq!(world.disk.position(1), handled);
}

// ------------------------------------------------------------------ quiet

/// Why: a stop hands out what is pending first, a held event on its usual
/// delay. It has to know when nothing is left, held streams among it.
#[test]
fn a_hub_is_quiet_once_nothing_waits_runs_or_is_held() {
    let mut world = World::new();
    let hub = world.start(1);
    let before = world.finish(hub.quiet());

    world.ledger.next_on(1, Does::Fails("busy"));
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
