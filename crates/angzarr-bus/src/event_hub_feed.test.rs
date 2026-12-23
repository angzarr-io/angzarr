//! A feed's messages: when each is answered, and that a busy handler never
//! slows the feed. Every answer done is checked against the store as it is
//! given (the fixture's broker), in every test here.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::Fault;
use angzarr_ports::{Position, StoreError, Waiting};
use angzarr_proto::v1::Cover;

use super::fixture::{event, ledger, now, Broker, Does, World, UNREAD};
use super::Answer;

const SECOND: Duration = Duration::from_secs(1);

fn at(next: u64) -> Position {
    Position {
        next,
        waiting: None,
    }
}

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
    assert_eq!(world.disk.position(1), at(1));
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

/// Why: B2. A held stream's messages would fill the broker's window, and stop
/// every other stream. Its mark is saved, so the hub is responsible for them:
/// the failing one is answered, and each that comes during the hold is, as it
/// comes, with no wait for the hold's end. After the hold they are all
/// handled, though the broker has none of them.
#[test]
fn a_held_streams_messages_are_answered_as_they_come() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Fails("target-away"));
    published(&world, &broker, 1, 3);
    world.run();
    assert_eq!(broker.unanswered(), []);
    world.disk.commit(1, 1);
    broker.publish(1, 3);
    world.run();
    assert_eq!(broker.unanswered(), [], "during the hold");
    assert_eq!(world.ledger.books_of(1).len(), 1, "which goes on");
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(4));
}

/// Why: 8d.2's second sequence. The mark stands, and a step reads to the end
/// of the stream. Before it writes, event 2 comes. Answered done, because the
/// mark stands, it would be lost: the step's write removes the mark, and a
/// crash then leaves nothing that says 2 is owed. So it waits for the step's
/// end, and is answered once it is handled itself.
#[test]
fn an_event_that_arrives_while_its_root_runs_is_not_answered_done() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Fails("target-away"));
    let gate = world.ledger.waits_on(1);
    published(&world, &broker, 1, 2);
    world.run();
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1).len(), 2, "the step runs");

    world.disk.commit(1, 1);
    let late = broker.publish(1, 2);
    world.run();
    assert_eq!(broker.unanswered(), [late]);

    // The step's write, and nothing after it.
    world.fuse.cut(1);
    drop(gate);
    world.run();
    assert_eq!(world.disk.position(1), at(2), "the mark is gone");
    world.crash();
    let hub = world.start_fed(1);
    now(hub.take_up()).expect("read");
    let _attached = world.attach(&hub, &broker);
    world.run();
    assert_eq!(world.disk.position(1), at(3));
    assert_eq!(broker.unanswered(), []);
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

/// Why: a broker sends an unanswered message again after its ack wait, each
/// time as a new delivery, and a window counts messages and not deliveries. A
/// stream busy or waiting for an hour would keep them all. The last delivery
/// is the one an answer still reaches; it alone is kept.
#[test]
fn a_message_sent_again_and_again_keeps_one_ticket() {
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
    assert_eq!(broker.answers().len(), 2, "one for each message");
}

/// Why: a position that cannot be read says nothing of what is saved. Answered
/// done while its stream's mark cannot be saved either, the message is gone
/// with nothing saved.
#[test]
fn a_message_is_not_answered_done_when_the_position_cannot_be_read() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.hide_positions(1);
    world.disk.faulty.fail([Fault::Unavailable]);
    published(&world, &broker, 1, 1);
    world.run();
    assert_eq!(broker.unanswered(), [0]);
    assert!(world.ledger.books().is_empty());
    broker.send_again();
    world.pass(SECOND);
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.disk.position(1), at(1));
}

/// Why: the same on a held stream. The turn touched nothing, so the mark
/// stands as it did, and goes on answering for the stream's messages. Were it
/// forgotten, they would fill the broker's window to the end of the hold.
#[test]
fn a_turn_that_touched_nothing_leaves_the_mark_as_it_was() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Fails("target-away"));
    published(&world, &broker, 1, 1);
    world.run();
    world.disk.hide_positions(1);
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1).len(), 1);
    world.disk.commit(1, 1);
    broker.publish(1, 1);
    world.run();
    assert_eq!(broker.unanswered(), []);
    world.pass(2 * SECOND);
    assert_eq!(world.disk.position(1), at(2));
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

/// Why: an edition's stream reads its parent's events below its fork. A
/// message that carries one of those must not have it handed as the edition's:
/// at position 0 only the store says where the edition begins.
#[test]
fn an_event_carried_from_below_an_editions_fork_is_not_handed() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    world.disk.commit(1, 3);
    let stream = super::tests::forked(world.disk.plain(), 1, 1);
    world.disk.commit_to(&stream, 1);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.send(&stream, 0, Some(event(0)));
    world.run();
    assert_eq!(world.ledger.books(), [(stream, vec![2])]);
    assert_eq!(broker.unanswered(), []);
}

/// Why: a long marked stream is handled book by book, and its mark stands to
/// the last of them. Its messages are answered at the first book's end; kept
/// until the position passed each, they would hold the window for as long as
/// the whole gap takes.
#[test]
fn a_marked_streams_messages_do_not_wait_for_its_whole_gap() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    world.disk.commit(1, 200);
    world.disk.put(1, 0, Some(Waiting::Unfinished));
    world.ledger.next_on(1, Does::StopsAt(5));
    let _gate = world.ledger.waits_on(1);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.publish(1, 199);
    world.run();
    assert_eq!(world.ledger.books_of(1).len(), 2, "the second runs");
    assert_eq!(broker.unanswered(), []);
}

/// Why: where the handler's store takes no write, neither position nor mark
/// can be saved, and no message may be answered done: it is asked for again,
/// after the hold's own delay. Once there is room the stream is handled, and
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
    assert_eq!(broker.answers(), [(0, Answer::Again(SECOND))]);

    broker.send_again();
    world.run();
    assert_eq!(broker.answers().len(), 1, "it is not marked: no answer");
    world.disk.faulty.refuse_writes(None);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(1));
    assert_eq!(broker.unanswered(), []);
}

/// Why: a mark that stands answers for the messages, whether it was there
/// before this failure or not, and also where the store then refuses to say
/// why. Asked for again, they would come back for the whole of an outage.
#[test]
fn a_failure_under_a_standing_mark_asks_for_no_message_again() {
    let already = [Waiting::Failed("target-away".into()), Waiting::Unfinished];
    for waiting in already {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        world.disk.commit(1, 1);
        world.disk.put(1, 0, Some(waiting));
        world.ledger.next_on(1, Does::Fails("target-slow"));
        world.disk.faulty.fail([Fault::Unavailable]);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        broker.publish(1, 0);
        world.run();
        assert_eq!(world.ledger.books_of(1).len(), 1, "it failed");
        assert_eq!(broker.answers(), [(0, Answer::Done)]);
    }
}

/// Why: B3. A parked, halted or suspended stream's messages are answered, so
/// that none is sent again however long it waits for its person.
#[test]
fn a_parked_and_a_halted_streams_messages_are_not_sent_again() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Parks("undecodable"));
    world.ledger.pause(2, true);
    for root in 1..=2 {
        published(&world, &broker, root, 2);
    }
    world.run();
    for root in 1..=2 {
        world.disk.commit(root, 1);
        broker.publish(root, 2);
    }
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.disk.position(2).waiting, Some(Waiting::Unfinished));
}

/// Why: a feed may carry more than one handler reads. What it does not read is
/// nobody's to keep: answered at once, or it holds the window for ever.
#[test]
fn a_message_of_a_stream_the_handler_does_not_read_is_answered() {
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
    assert_eq!(broker.answers(), [(0, Answer::Done)]);
    assert!(world.disk.reads().is_empty());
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
/// the end": the message stays the hub's to handle, under a mark, and is tried
/// again.
#[test]
fn an_event_told_of_and_not_yet_readable_is_waited_for() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.publish(1, 0);
    world.run();
    assert!(world.disk.position(1).waiting.is_some());
    world.disk.commit(1, 1);
    world.pass(SECOND);
    assert_eq!(world.disk.position(1), at(1));
    assert_eq!(world.ledger.books_of(1), [[0]]);
}

/// Why: the same with the stream marked. Events 3 and 4 were answered done
/// under the mark, and the store has them not yet when the hold ends. A step
/// that reads to where the store ends has not read to the stream's end: were
/// the mark to go with it, a crash would lose both.
#[test]
fn a_mark_stays_while_the_store_is_behind_what_was_told() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.ledger.next_on(1, Does::Fails("target-away"));
    world.disk.commit(1, 3);
    for sequence in 0..5 {
        broker.publish(1, sequence);
    }
    world.run();
    assert_eq!(broker.unanswered(), []);
    world.fuse.cut(1);
    world.pass(SECOND);
    let position = world.disk.position(1);
    assert_eq!(position.next, 3);
    assert_eq!(position.waiting, Some(Waiting::Unfinished));
}

/// Why: a message that carried its event saves the read of it, which over a
/// network is a call for each event. Only where nothing else is owed: a
/// stream that is marked is read, for the event's own message says nothing of
/// where the stream ends. Where history can be purged the store is always
/// read: the copy may be of an event a purge has deleted.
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
    let reads = usize::from(cfg!(feature = "purge"));
    assert_eq!(world.disk.reads().len(), reads);

    // Not the next event: the gap is read, and the copy with it.
    world.disk.commit(1, 2);
    broker.publish_whole(1, 2);
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1, 2]);
    assert_eq!(world.disk.reads().len(), reads + 1);
}

/// Why: the same on a marked stream. Taking the carried event for the whole of
/// what is owed would remove the mark with events 0 and 2 to 4 behind it.
#[test]
fn a_marked_streams_events_are_read_whatever_a_message_carried() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    world.disk.commit(1, 5);
    world.disk.put(1, 1, Some(Waiting::Unfinished));
    let _attached = world.attach(&hub, &broker);
    broker.publish_whole(1, 1);
    world.run();
    assert_eq!(world.ledger.books_of(1), [[1, 2, 3, 4]]);
    assert_eq!(world.disk.position(1), at(5));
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
    broker.fail(StoreError::PurgeNotEnabled);
    world.run();
    assert_eq!(attached.take(), Some(Err(StoreError::PurgeNotEnabled)));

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
    assert_eq!(world.disk.position(1), at(1));
    assert_eq!(broker.unanswered(), []);
}

/// Why: ruling 75 over a broker. A stop answers a waiting stream's message
/// done only when the mark is saved, and takes no message after it was asked.
/// The attachment then ends, so the host knows the feed is let go.
#[test]
fn a_stop_answers_what_it_marked_and_the_attachment_ends() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let gate = world.ledger.waits_on(1);
    let hub = world.start_fed(1);
    let attached = world.attach(&hub, &broker);
    published(&world, &broker, 1, 1);
    world.run();
    published(&world, &broker, 2, 1);
    world.run();
    let stopping = world.pool.spawn_watched(hub.stop());
    world.run();
    let after = broker.publish(3, 0);
    drop(gate);
    world.run();
    let stopping = stopping.take().expect("stopped");
    assert_eq!(broker.unanswered(), [1, after], "not marked yet");
    assert!(attached.take().is_none());

    world.finish(stopping.mark());
    world.run();
    assert_eq!(broker.unanswered(), [after], "never taken");
    assert_eq!(world.disk.position(2).waiting, Some(Waiting::Unfinished));
    assert_eq!(attached.take(), Some(Ok(())));
}

/// Why: a stop also finds messages that need no mark of its: their stream was
/// handled by another process, or was marked before. Each is answered, or the
/// broker sends it again to the next start for nothing.
#[test]
fn a_stop_answers_what_needs_no_mark() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let gate = world.ledger.waits_on(1);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    for root in 1..=3 {
        published(&world, &broker, root, 1);
        world.run();
    }
    world.disk.put(2, 1, None);
    world.disk.put(3, 0, Some(Waiting::Unfinished));
    let stopping = world.pool.spawn_watched(hub.stop());
    drop(gate);
    world.run();
    let stopping = stopping.take().expect("stopped");
    assert_eq!(broker.unanswered(), [1, 2]);
    world.finish(stopping.mark());
    world.run();
    assert_eq!(broker.unanswered(), []);
}

/// Why: a stop hears of one stream from several sides, and an old message says
/// less than a later commit. What is owed is up to the highest: by the lower,
/// a stream handled that far would count as done, and its last events be lost.
#[test]
fn a_stop_goes_by_the_highest_head_told_of() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let gate = world.ledger.waits_on(1);
    let hub = world.start(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(2, 3);
    broker.publish(2, 0);
    world.run();
    world.disk.put(2, 1, None);
    let stopping = world.pool.spawn_watched(hub.stop());
    drop(gate);
    world.run();
    let left = world.finish(stopping.take().expect("stopped").mark());
    assert_eq!(left.len(), 1);
    assert_eq!((left[0].from, left[0].head), (Some(1), 3));
    assert_eq!(world.disk.position(2).waiting, Some(Waiting::Unfinished));
}

/// Why: a mark the stop could not save answers nothing: the broker still has
/// the message, and that is what is left of it.
#[test]
fn a_stop_that_cannot_save_leaves_its_messages_unanswered() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let gate = world.ledger.waits_on(1);
    let hub = world.start_fed(1);
    let attached = world.attach(&hub, &broker);
    published(&world, &broker, 1, 1);
    published(&world, &broker, 2, 1);
    world.run();
    let stopping = world.pool.spawn_watched(hub.stop());
    world.run();
    drop(gate);
    world.run();
    let twice = [Fault::Unavailable, Fault::Unavailable];
    world.disk.faulty.fail(twice);
    let stopping = stopping.take().expect("stopped");
    world.finish(stopping.mark());
    world.run();
    assert_eq!(broker.unanswered(), [1]);
    assert_eq!(attached.take(), Some(Ok(())));
}

/// Why: marked at the stop, its message unanswered, then a crash: the broker
/// sends it again and the start finds the mark. Both name one stream, and it
/// is handled once.
#[test]
fn a_stream_marked_at_a_stop_and_sent_again_is_handled_once() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    world.disk.commit(1, 1);
    world.disk.put(1, 0, Some(Waiting::Unfinished));
    broker.publish(1, 0);
    let hub = world.start_fed(1);
    now(hub.take_up()).expect("read");
    let _attached = world.attach(&hub, &broker);
    world.run();
    assert_eq!(world.ledger.books_of(1), [[0]]);
    assert_eq!(broker.unanswered(), []);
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
