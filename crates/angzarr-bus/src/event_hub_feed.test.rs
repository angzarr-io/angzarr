//! A feed's messages: when each is answered, and that a busy handler never
//! slows the feed. Every answer done is checked against the store as it is
//! given (the fixture's broker), in every test here.

use std::convert::Infallible;
use std::future::{poll_fn, Future as _};
use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::StoreError;
use angzarr_proto::v1::Cover;

use super::fixture::{
    again, elsewhere, failure, key, ledger, Broker, Disk, Does, World, LATER, UNREAD,
};
use super::{Answer, Brought, Feed, Handled, Notice};
use crate::component::local_pool::locked;
use crate::component::Deadline;

const SECOND: Duration = Duration::from_secs(1);

/// Events `0..count` of the ledger of `root`, stored, and a message for each.
fn published(world: &World, broker: &Arc<Broker>, root: u8, count: u64) {
    world.disk.commit(root, count);
    for sequence in 0..count {
        broker.publish(root, sequence);
    }
}

/// Why: the promise, plainly. A message is answered done once its event is
/// handled and the position saved: not when it is taken, nor while its step
/// runs.
#[test]
fn a_message_is_answered_done_once_its_position_is_saved() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 1, "its step runs");
    assert!(broker.answers().is_empty());
    drop(gate);
    world.run();
    assert_eq!(broker.answers(), [(0, Answer::Done)]);
    assert_eq!(world.disk.position(1), 1);
}

/// Why: a broker redelivers, and one message in a burst stands for all those
/// before it. A repeat is answered from the position, never handed again.
#[test]
fn a_repeated_message_is_answered_and_not_handed() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    published(&world, &broker, 1, 2);
    world.run();
    broker.publish(1, 0);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1]);
}

/// Why: B1. A handler busy for minutes must not stop its feed: a server drops
/// a reader that is too slow, and it would fill up again and be dropped again.
/// Every message is taken as it comes, with the one instance busy throughout.
#[test]
fn a_busy_handler_never_stops_the_feed() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 300);
    published(&world, &broker, 2, 300);
    world.run();
    assert_eq!(broker.untaken(), 0);
    assert!(broker.answers().is_empty(), "and none is answered early");
    drop(gate);
    world.run();
    assert_eq!(broker.unanswered(), []);
}

/// A feed that has a message whenever it is asked, until the ledger's event is
/// handled or `ENOUGH` are taken.
struct Unceasing {
    disk: Arc<Disk>,
    taken: Arc<AtomicU32>,
}

const ENOUGH: u32 = 1000;

impl Feed for Unceasing {
    type Ticket = ();
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<()>, StoreError> {
        if self.disk.position(1) == 1 || self.taken.load(Ordering::Relaxed) == ENOUGH {
            std::future::pending::<()>().await;
        }
        self.taken.fetch_add(1, Ordering::Relaxed);
        Ok(Brought::Notice(Notice {
            stream: key(1),
            head: 1,
            pages: Vec::new(),
            trace: None,
            redelivered: false,
            ticket: Some(()),
        }))
    }

    async fn answer(&self, (): (), _: Answer) -> Result<(), StoreError> {
        Ok(())
    }
}

/// Why: an executor runs what an attachment woke once the attachment waits. A
/// broker with a message always ready would never let it, and the handler
/// would be given nothing for as long as the messages came.
#[test]
fn a_feed_that_always_has_a_message_does_not_keep_the_handler_from_its_work() {
    let mut world = World::new();
    let hub = world.start_fed(1);
    world.disk.commit(1, 1);
    let taken = Arc::new(AtomicU32::new(0));
    let feed = Unceasing {
        disk: Arc::clone(&world.disk),
        taken: Arc::clone(&taken),
    };
    let _attached = world.pool.spawn_watched(hub.attach(feed));
    world.run();
    assert_eq!(world.disk.position(1), 1);
    let taken = taken.load(Ordering::Relaxed);
    assert!(taken < ENOUGH, "{taken}");
}

/// Why: the design's sketch kept one ticket a stream. A burst on one stream
/// would then have one message answered, and the rest only when the broker
/// sent them again: for half a minute they hold the whole window, and nothing
/// else is sent. Each message is answered with the position that passed it.
#[test]
fn a_burst_on_one_stream_leaves_no_message_unanswered() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    published(&world, &broker, 1, 100);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(broker.answers().len(), 100, "none was sent twice");
}

/// Why: nothing says of a stream that is held that its events are owed, so
/// none of its messages may be answered done: a crash would lose the event.
/// Each is asked for again, and is done once it comes and its event is handled.
#[test]
fn a_held_streams_messages_are_asked_for_again() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Away("target-away"));
    published(&world, &broker, 1, 2);
    world.run();
    assert_eq!(broker.answers(), [(0, again(2)), (1, again(2))]);

    broker.send_again();
    world.run();
    let all = [(0, again(2)), (1, again(2)), (0, again(2)), (1, again(2))];
    assert_eq!(broker.answers(), all);
    world.pass(SECOND);
    broker.send_again();
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.disk.position(1), 2);
}

/// Why (BUS-AWAY-001): this copy tries by itself, and the broker is for the case that it is
/// gone, as in a release that restarts the target with it. So each try has the event come
/// again as late as the next one and no later than the one after that: sooner, it would only
/// be given back, and after the longest pause each time a release would hold up orders for
/// that long. Nothing that comes so is a try.
#[test]
fn a_held_streams_message_comes_again_soon_after_the_next_try() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    for _ in 0..8 {
        world.ledger.next_on(1, Does::Away("target-away"));
    }
    published(&world, &broker, 1, 1);
    world.run();
    let pauses = [1, 2, 4, 8, 16, 32, 60, 60];
    for (tries, pause) in (1..).zip(pauses.windows(2)) {
        broker.bring_again(0);
        world.run();
        let later = (0, again(pause[1]));
        assert_eq!(broker.answers().last(), Some(&later), "{tries} tries");
        let next = Duration::from_secs(pause[0].unsigned_abs());
        world.pass(next - Duration::from_millis(1));
        assert_eq!(world.ledger.books_of(1).len(), tries, "not before");
        world.pass(Duration::from_millis(1));
    }
    assert_eq!(world.ledger.books_of(1).len(), 8);
}

/// Why (BUS-AWAY-001): each new event has the stream tried at once. Were each such try one
/// more failure in a row, a busy stream would wait for the longest pause after its target was
/// away for a moment, here and at the broker, and somebody would be called at once.
#[test]
fn new_events_in_a_short_outage_lengthen_no_pause() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    for event in 0..12 {
        world.ledger.next_on(1, Does::Away("target-away"));
        world.disk.commit(1, 1);
        broker.publish(1, event);
        world.run();
        assert_eq!(
            world.ledger.books_of(1).len() as u64,
            event + 1,
            "it is tried"
        );
        assert_eq!(broker.answers().last(), Some(&(event as usize, again(2))));
    }
    let held = world.ledger.held();
    assert!(
        held.iter().all(|(_, _, failures)| *failures == 1),
        "{held:?}"
    );
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), 12);
}

/// Why (BUS-AWAY-001): a stream that always has new events comes to an alert, and to longer
/// pauses, all the same: what a new event began leaves the pause the end that it had.
#[test]
fn a_busy_stream_counts_its_pauses_all_the_same() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    for _ in 0..40 {
        world.ledger.next_on(1, Does::Away("target-away"));
    }
    // The pauses: 1, 2 and 4 seconds.
    for event in 0..15 {
        world.disk.commit(1, 1);
        broker.publish(1, event);
        world.run();
        world.pass(SECOND / 2);
    }
    let most = world.ledger.held().iter().map(|held| held.2).max();
    assert_eq!(most, Some(4));
}

/// Why (BUS-FEED-003, C-1476): an event that failed is not handled, nor is one
/// that waits behind it, whatever letter is kept. Done, the broker would forget
/// both. Each is asked for again; brought again, the later one has the failed one
/// tried first, and once that is handled follows it, with no further event of the
/// stream.
#[test]
fn an_event_given_up_is_asked_for_again_and_what_waits_behind_it() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::GivesUp("bad-event"));
    // The one instance is busy until all three are taken.
    let gate = world.ledger.waits_on(2);
    published(&world, &broker, 2, 1);
    world.run();
    published(&world, &broker, 1, 3);
    world.run();
    drop(gate);
    world.run();
    assert_eq!(broker.answers()[1..], [(1, LATER), (2, LATER), (3, LATER)]);
    assert_eq!(world.ledger.books_of(1).len(), 1, "one round of tries");
    assert!(world.disk.letter(1).is_some());

    world.pass(PAUSE);
    broker.bring_again(3);
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1, 2, 0, 1, 2]);
    assert_eq!(world.disk.letter(1), None);
    broker.send_again();
    world.run();
    assert_eq!(broker.unanswered(), []);
}

/// Why (C-1511): a message that comes while a step gives its stream's event up,
/// or that event's own sent again, waits behind it like any other. It is asked for
/// again with the rest: left for a turn of its own it would have the event tried
/// once more at once, for each that comes so.
#[test]
fn a_message_that_comes_while_an_event_is_given_up_is_asked_for_again() {
    let mut world = World::one_a_call();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let (open, gate) = futures_channel::oneshot::channel();
    (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
    published(&world, &broker, 1, 1);
    world.run();
    world.disk.commit(1, 1);
    broker.publish_whole(1, 1);
    broker.publish_whole(1, 0);
    world.run();
    assert!(broker.answers().is_empty(), "while the step runs");

    open.send(()).expect("it waits");
    world.run();
    assert_eq!(broker.answers(), [(0, LATER), (2, LATER), (1, LATER)]);
    assert_eq!(world.ledger.books_of(1), [[0]], "one round of tries");
}

/// Why: a broker that always has more would never let a copy that is to stop be done. It
/// takes no more, gives back what waits for another copy to have at once, and is not held
/// up by it; what its handler is at is finished, and the rest of that stream goes back only
/// then, or another copy would find the first event missing and begin it as well.
#[test]
fn a_copy_that_leaves_finishes_what_it_is_at_and_gives_the_rest_back() {
    let mut world = World::one_a_call();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 2);
    world.run();
    published(&world, &broker, 2, 2);
    world.run();
    assert_eq!(world.ledger.books(), [(ledger(1), vec![0])], "at the first");

    hub.leave();
    published(&world, &broker, 3, 1);
    world.run();
    assert_eq!(broker.answers(), [(2, Answer::Left), (3, Answer::Left)]);
    assert_eq!(broker.untaken(), 1);
    drop(gate);
    world.run();
    let answers = broker.answers();
    assert_eq!(answers[2..], [(0, Answer::Done), (1, Answer::Left)]);
    assert_eq!(
        world.ledger.books(),
        [(ledger(1), vec![0])],
        "and nothing else"
    );
    assert!(attached.take().is_some(), "its connection is let go");
}

/// Why: a stop goes on with what no broker has: nobody else would hand it. So an event
/// that a commit tells of is handled, and what its caller waits for.
#[test]
fn a_copy_that_leaves_its_broker_goes_on_with_what_the_store_tells_of() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    hub.leave();
    world.disk.commit(1, 1);
    let called = world
        .pool
        .spawn_watched(hub.call(&key(1), 1, Deadline::NONE));
    world.run();
    drop(called);
    assert_eq!(world.disk.position(1), 1);
}

/// Why: after a copy is killed, two others find its events together: one begins, and the
/// other holds the stream for as long as that one may take at most, a minute of a reactor.
/// Told to stop, the other waited for it, though it had nothing to do: in the cluster a
/// release took its pod's whole time. The event is the first one's, or, if that dies, of
/// whoever is there after. So it is where what the handler needs is away: the broker was
/// asked for the event again, and brings it to whoever is there. It is so whether the copy
/// finds that before it leaves or as it does.
#[test]
fn a_copy_that_leaves_waits_for_nothing_that_the_broker_has() {
    const A_MINUTE: i64 = 60_000;
    for (nth, after) in (0..3).flat_map(|nth| [(nth, false), (nth, true)]) {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        let finds = match nth {
            0 => elsewhere(A_MINUTE),
            1 => Handled::NeedAway(failure("target-away")),
            _ => Handled::Away(failure("logic-away")),
        };
        let (open, gate) = futures_channel::oneshot::channel();
        let mut open = Some(open);
        world.ledger.next_on(1, Does::WaitsAndFinds(gate, finds));
        if !after {
            open.take();
        }
        published(&world, &broker, 1, 1);
        world.run();
        hub.leave();
        world.run();
        drop(open);
        let quiet = world.pool.spawn_watched(hub.quiet());
        world.run();
        let case = format!("case {nth}, found after: {after}");
        assert!(quiet.take().is_some(), "{case}");
        assert!(
            matches!(broker.answers()[..], [(0, Answer::Again(_))]),
            "{case}"
        );
        world.pass(SECOND);
        assert_eq!(world.disk.position(1), 0, "{case}: not begun again");
    }
}

/// Why: in an outage many streams wait, and each longer than it is held, until the handler has
/// room for it. The broker brought the event's message to another copy meanwhile, so it does not
/// come here again. That says nothing against it: whoever has it has it to handle.
#[test]
fn a_copy_that_leaves_knows_long_after_that_the_broker_has_an_event() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    (0..9).for_each(|_| world.ledger.next_on(1, Does::NeedAway("target-away")));
    published(&world, &broker, 1, 1);
    world.run();
    let gate = world.ledger.waits_on(2);
    published(&world, &broker, 2, 1);
    world.run();
    world.pass(SECOND * 3600);
    drop(gate);
    world.run();
    assert!(world.ledger.books_of(1).len() > 1, "tried again since");
    assert_eq!(world.disk.position(2), 1);

    hub.leave();
    let quiet = world.pool.spawn_watched(hub.quiet());
    world.run();
    assert!(quiet.take().is_some(), "it is left to the broker");
    assert_eq!(world.disk.position(1), 0);
}

/// Why: what no broker has nobody else is told of, so a copy that is to stop goes on trying
/// it: an event that only a commit told of, though the broker brought the one before it, and
/// everything of a hub that no broker feeds.
#[test]
fn a_copy_that_leaves_goes_on_with_what_it_holds_and_no_broker_has() {
    for (is_fed, brought) in [(true, 1), (true, 0), (false, 0)] {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        let hub = world.start(1);
        let _attached = is_fed.then(|| world.attach(&hub, &broker));
        // Still so when it is tried once more as it leaves.
        (0..3).for_each(|_| world.ledger.next_on(1, Does::NeedAway("target-away")));
        published(&world, &broker, 1, brought);
        world.run();
        world.disk.commit(1, 1);
        world.run();
        hub.leave();
        world.run();
        let quiet = world.pool.spawn_watched(hub.quiet());
        world.run();
        let case = format!("fed: {is_fed}, brought: {brought}");
        assert!(quiet.take().is_none(), "{case}: it is waited for");
        (0..100).for_each(|_| world.pass(SECOND));
        assert_eq!(world.disk.position(1), brought + 1, "{case}");
        assert!(quiet.take().is_some(), "{case}");
    }
}

/// Why: a step that a stop cuts off has saved nothing, and its event waits at the broker
/// for an answer. Another copy is there, and it need not wait until the broker asks itself
/// what became of the first.
#[test]
fn an_event_that_a_stop_cuts_off_goes_back_at_once() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let _gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 1);
    world.run();
    hub.leave();
    world.run();
    assert_eq!(broker.answers(), [], "it is at it");
    hub.cut().fire();
    let _stopped = world.pool.spawn_watched(hub.stop());
    world.run();
    assert_eq!(broker.answers(), [(0, Answer::Left)]);
}

/// Why: the review's third finding. A message comes as a step ends: after the
/// hub has answered what it had, before the stream is given back. It is merged
/// into a stream whose position already covers it. It must still be answered,
/// or it holds a place in the window until it is sent again.
#[test]
fn a_message_that_comes_as_the_step_ends_is_answered() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 1);
    world.run();
    // The repeat is published now, and taken in the turn that ends the step.
    broker.publish(1, 0);
    drop(gate);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.ledger.books_of(1).len(), 1);
}

/// Why: a broker sends an unanswered message again after its ack wait, or has the
/// event twice, and the hub cannot tell which. An answer too many reaches nobody; one too
/// few leaves a place in the window taken. The handler is given the event once all the same.
#[test]
fn a_message_sent_again_and_again_is_answered_each_time() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 2);
    world.run();
    for _ in 0..100 {
        broker.send_again();
        world.run();
    }
    drop(gate);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(broker.answers().len(), 2 * 101, "one for each delivery");
    assert_eq!(world.ledger.books_of(1).len(), 1);
}

/// Why: a position that cannot be read says nothing of what is saved.
/// Answered done, the message is gone with nothing saved.
#[test]
fn a_message_is_not_answered_done_when_the_position_cannot_be_read() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.hide_positions(1);
    published(&world, &broker, 1, 1);
    world.run();
    assert_eq!(broker.unanswered(), [0]);
    assert!(world.ledger.books().is_empty());
    broker.send_again();
    world.pass(SECOND);
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.disk.position(1), 1);
}

/// Why: a message brought its event and a later one told of the next. The
/// carried event is handed without a look at the store, so nothing but what
/// was told says that the stream goes on.
#[test]
fn a_carried_event_does_not_end_a_stream_told_of_further() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(2);
    published(&world, &broker, 2, 1);
    world.run();
    world.disk.commit(1, 2);
    broker.publish_whole(1, 0);
    broker.publish(1, 1);
    world.run();
    drop(gate);
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1]);
    assert_eq!(broker.unanswered(), []);
}

/// Why: where the handler's store takes no write, neither position nor letter
/// can be saved, and no message may be answered done: it is asked for again. Once there is room the stream is handled, and
/// the message answered when it comes again.
#[test]
fn a_handler_whose_store_is_full_answers_nothing_done() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let full = StoreError::unwritable(angzarr_ports::Cause::new("disk-full", []));
    world.disk.faulty.refuse_writes(Some(full));
    published(&world, &broker, 1, 1);
    world.run();
    assert_eq!(broker.answers(), [(0, again(2))]);

    broker.send_again();
    world.run();
    assert_eq!(broker.answers(), [(0, again(2)), (0, again(2))]);
    world.disk.faulty.refuse_writes(None);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), 1);
    broker.send_again();
    world.run();
    assert_eq!(broker.unanswered(), []);
}

/// Why (BUS-FEED-003, C-1476): nobody handled the events of a stream that a
/// suspension covers. They are asked for again, not sooner than the longest
/// delay, and once it is lifted the broker brings what waited.
#[test]
fn a_suspended_streams_messages_are_asked_for_again() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.pause(2, true);
    published(&world, &broker, 2, 2);
    world.run();
    assert_eq!(broker.answers(), [(0, LATER), (1, LATER)]);
    assert_eq!(world.disk.faulty.attempts(), 0);

    world.ledger.pause(2, false);
    broker.send_again();
    world.run();
    assert_eq!(world.ledger.books_of(2).concat(), [0, 1]);
    assert_eq!(broker.unanswered(), []);
}

/// Why (BUS-FEED-003, ruling 461): in a rolling release an old copy shares the
/// consumer with a new one that reads one aggregate more, and is brought its events
/// too. Told done, the broker would forget them, and nobody would have handled them.
#[test]
fn a_message_of_a_stream_this_copy_does_not_read_is_left_to_another() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let unread = Cover {
        aggregate: UNREAD.to_string(),
        ..ledger(1)
    };
    broker.send(&unread, 0, None);
    world.run();
    assert_eq!(broker.answers(), [(0, LATER)]);
    assert!(world.disk.reads().is_empty());
}

/// How long a stream that stopped waits for its next try.
const PAUSE: Duration = Duration::from_secs(60);

/// Why (ruling 634): a thousand events wait behind the one that fails, and the broker
/// brings each of them again, one after another. A try for each would repeat what the
/// handler does outside, the alert and the write of the dead letter a hundred times a
/// pause. What comes before the next try is due is asked for again, and nothing else
/// happens.
#[test]
fn a_thousand_messages_that_wait_cause_one_try_a_pause() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    (0..100).for_each(|_| world.ledger.next_on(1, Does::NeedAway("target-away")));
    let gate = world.ledger.waits_on(2);
    published(&world, &broker, 2, 1);
    world.run();
    world.disk.commit(1, 1_000);
    for sequence in 0..1_000 {
        broker.publish_whole(1, sequence);
    }
    world.run();
    drop(gate);
    world.run();
    for tries in 1..=4 {
        for number in 1..=1_000 {
            broker.bring_again(number);
            world.run();
        }
        assert_eq!(world.ledger.books_of(1).len(), tries, "one a pause");
        world.pass(PAUSE);
    }
}

/// Why (ruling 633): a stream that is held, here for an event that the store does not
/// have, can have more events than a copy may hold messages. Kept for the whole hold,
/// they would take every place, and no other stream would be brought its own. Each is
/// given back as it comes; a new one as soon as it caused a try.
#[test]
fn what_comes_for_a_held_stream_is_given_back_at_once() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.publish_whole(1, 1);
    world.run();
    let quarter = Duration::from_millis(250);
    world.pass(quarter);
    broker.publish_whole(1, 2);
    broker.bring_again(0);
    world.run();
    assert_eq!(
        broker.answers(),
        [(0, again(2)), (0, again(2)), (1, again(2))]
    );

    world.disk.commit(1, 3);
    world.pass(2 * SECOND);
    assert_eq!(world.disk.position(1), 3, "with no message to say so");
    broker.bring_again(0);
    broker.bring_again(1);
    world.run();
    assert_eq!(broker.unanswered(), []);
}

/// Why (ruling 634): the pause is for what has waited already. An event that is new
/// tries the one before it at once, and so does whoever puts the dead letter back.
#[test]
fn a_new_event_and_a_put_back_do_not_wait_for_the_pause() {
    for put_back in [false, true] {
        let mut world = World::one_a_call();
        let broker = Broker::new(&world.disk);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        world.ledger.next_on(1, Does::GivesUp("bad-event"));
        published(&world, &broker, 1, 1);
        world.run();
        assert!(world.disk.letter(1).is_some());

        match put_back {
            true => drop(world.pool.spawn_watched(hub.put_back(&key(1), 0))),
            false => {
                world.disk.commit(1, 1);
                broker.publish_whole(1, 1);
            }
        }
        world.run();
        assert_eq!(world.disk.position(1), world.disk.head(1));
        broker.bring_again(0);
        world.run();
        assert_eq!(broker.unanswered(), [], "the stream goes on");
    }
}

/// Why: a store that hangs in the read for one damaged copy would keep every other
/// message from being taken, and those that are handled from being answered.
#[test]
fn a_damaged_copy_whose_position_hangs_holds_up_no_other_message() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let hangs = world.disk.hang_position();
    broker.publish_damaged(1, 0);
    world.run();
    published(&world, &broker, 2, 1);
    world.run();
    assert_eq!(broker.answers(), [(1, Answer::Done)]);
    drop(hangs);
    world.run();
    assert_eq!(broker.answers(), [(1, Answer::Done), (0, LATER)]);
}

/// Why (rulings 417, 461): nobody knows an edition, so no store has such a stream.
/// Taken, its event is missing for ever, and the stream is held for good. It was
/// not handled either, so its broker is not told that it was.
#[test]
fn a_message_that_names_an_edition_is_asked_for_again_and_not_taken() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    let what_if = Cover {
        edition: Some("what-if".to_string()),
        ..ledger(1)
    };
    broker.send(&what_if, 0, None);
    world.run();
    assert_eq!(broker.answers(), [(0, LATER)]);
    assert!(world.disk.reads().is_empty());
    assert_eq!(world.ledger.held(), []);
}

/// Why (C-1483): bytes that a broker damaged are not the event's own. Handed, or
/// read from the store in their place, they would be a try of the handler's; and
/// if its event cannot be read there either, its dead letter. The copy is asked
/// for again and nothing else happens, until the stream's next event has the
/// event read; then a copy that says which event it is of is known to be handled.
#[test]
fn a_copy_too_damaged_to_read_is_asked_for_again_and_fails_nothing() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 1);
    broker.publish_damaged(1, 0);
    broker.send_nameless();
    world.run();
    assert_eq!(broker.answers(), [(0, LATER), (1, LATER)]);
    assert!(world.ledger.books().is_empty());
    assert_eq!((world.disk.reads(), world.disk.letter(1)), (vec![], None));

    world.disk.commit(1, 1);
    broker.publish_whole(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1]);
    broker.send_again();
    world.run();
    assert_eq!(
        broker.unanswered(),
        [1],
        "which event it is of, nobody knows"
    );
}

/// Why: a position that cannot be read does not say that the event of a damaged
/// copy is handled.
#[test]
fn a_damaged_copy_is_asked_for_again_when_the_position_cannot_be_read() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    world.disk.commit(1, 1);
    world.disk.put(1, 1);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.hide_positions(1);
    broker.publish_damaged(1, 0);
    world.run();
    assert_eq!(broker.answers(), [(0, LATER)]);
}

/// Why: a message can overtake the events before it, or bring one whose
/// predecessors the broker no longer has. The gap is read from the store, and
/// every event handed once, in order, whatever the order of the messages.
#[test]
fn messages_out_of_order_are_handed_in_order() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 5);
    for sequence in [4, 2, 3] {
        broker.publish(1, sequence);
    }
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1, 2, 3, 4]);
    assert_eq!(broker.unanswered(), []);
}

/// Why: the store a handler reads may be behind the feed that told of the
/// event (another process's, or a copy). Finding nothing there is not "read to
/// the end": the message stays unanswered, and the event is tried for again.
#[test]
fn an_event_told_of_and_not_yet_readable_is_waited_for() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.publish(1, 0);
    world.run();
    assert_eq!(broker.answers(), [(0, again(2))]);
    broker.send_again();
    world.disk.commit(1, 1);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), 1);
    assert_eq!(world.ledger.books_of(1), [[0]]);
}

/// Why: a message that carried its event saves the read of it, which over a
/// network is a call for each event. Where it is not the next one, those missing
/// before it are read, and it is not.
#[test]
fn an_event_a_message_carried_saves_the_read_of_it() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 1);
    broker.publish_whole(1, 0);
    world.run();
    assert_eq!(world.ledger.books_of(1), [[0]]);
    assert!(world.disk.reads().is_empty());

    // Not the next event: the gap is read.
    world.disk.commit(1, 2);
    broker.publish_whole(1, 2);
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1, 2]);
    assert_eq!(world.disk.read_of(1), [[1]]);
}

/// Why: a connection that breaks ends its attachment and nothing else. The
/// host is told why, attaches another, and what was unanswered comes again on
/// it.
#[test]
fn a_broken_feed_is_answered_and_another_attached() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let attached = world.attach(&hub, &broker);
    let gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 1);
    world.run();
    broker.fail(StoreError::DeleteNotEnabled);
    world.run();
    assert_eq!(attached.take(), Some(Err(StoreError::DeleteNotEnabled)));

    let _again = world.attach(&hub, &broker);
    world.run();
    drop(gate);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.ledger.books_of(1).len(), 1, "handed once");
}

/// Why: an instance the host's executor drops takes its step with it. The
/// messages that waited for that step are not forgotten, nor is their stream
/// taken for one still running: another instance handles it, and they are
/// answered.
#[test]
fn a_step_dropped_by_the_executor_loses_no_message() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(2);
    let _attached = world.attach(&hub, &broker);
    let _gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 1);
    world.run();
    world.pool.abort(0);
    world.run();
    assert_eq!(world.disk.position(1), 1);
    assert_eq!(broker.unanswered(), []);
}

/// Why: a stop takes no message after it was asked, and leaves those of a
/// stream that only waited unanswered: nothing says that their events are owed
/// but the broker, which brings them to the next start. The attachment then
/// ends, so the host knows the feed is let go.
#[test]
fn a_stop_leaves_what_waited_to_its_feed_and_the_attachment_ends() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let gate = world.ledger.waits_on(1);
    let hub = world.start_fed(1);
    let attached = world.attach(&hub, &broker);
    published(&world, &broker, 1, 1);
    world.run();
    published(&world, &broker, 2, 1);
    world.run();
    let _stopping = world.pool.spawn_watched(hub.stop());
    world.run();
    let after = broker.publish(3, 0);
    world.disk.commit(3, 1);
    assert_eq!(attached.take(), None, "a step still runs");
    drop(gate);
    world.run();
    assert_eq!(broker.unanswered(), [1, after]);
    assert_eq!(attached.take(), Some(Ok(())));

    world.crash();
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!((world.disk.position(2), world.disk.position(3)), (1, 1));
}

/// Why: a dropped hub holds no message and keeps no connection: the
/// attachment ends, and what was unanswered is the broker's again.
#[test]
fn a_dropped_hub_lets_its_feed_go() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let attached = world.attach(&hub, &broker);
    world.run();
    drop(hub);
    world.run();
    assert_eq!(attached.take(), Some(Ok(())));
    assert_eq!(world.pool.live(), 0);
}

/// A feed whose broker gives a message to another copy unless it is kept from it:
/// how often its keeping was polled, and what ends it.
struct Kept {
    polled: Arc<AtomicU32>,
    broker: super::fixture::Connection,
    lost: Mutex<Option<futures_channel::oneshot::Receiver<()>>>,
}

impl Feed for Kept {
    type Ticket = usize;
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<usize>, StoreError> {
        self.broker.next().await
    }

    async fn answer(&self, ticket: usize, answer: Answer) -> Result<(), StoreError> {
        self.broker.answer(ticket, answer).await
    }

    async fn keep(&self) -> Result<Infallible, StoreError> {
        let lost = locked(&self.lost).take().expect("one keeps");
        let mut lost = pin!(lost);
        poll_fn(|cx| {
            self.polled.fetch_add(1, Ordering::SeqCst);
            lost.as_mut().poll(cx)
        })
        .await
        .expect("the test says when");
        Err(StoreError::DeleteNotEnabled)
    }
}

/// Why (ruling 607): a step may take longer than the broker waits, and the last
/// ones run on after a stop, when nothing more is taken. Not kept for them, their
/// events would be handed to another copy while this one is at them. And a feed
/// that cannot keep what it holds any more has lost its connection, which its
/// attachment ends with.
#[test]
fn a_feed_keeps_what_it_holds_until_the_last_step_has_ended() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let polled = Arc::new(AtomicU32::new(0));
    let (lose, lost) = futures_channel::oneshot::channel();
    let feed = Kept {
        polled: Arc::clone(&polled),
        broker: broker.connect(),
        lost: Mutex::new(Some(lost)),
    };
    let attached = world.pool.spawn_watched(hub.attach(feed));
    let _at_it = world.ledger.waits_on(1);
    published(&world, &broker, 1, 1);
    world.run();
    assert!(polled.load(Ordering::SeqCst) > 0);

    let _stopping = world.pool.spawn_watched(hub.stop());
    world.run();
    assert!(attached.take().is_none(), "a step runs on");
    lose.send(()).expect("it still keeps");
    world.run();
    let ended = attached.take().expect("it ends");
    assert!(ended.is_err());
}
