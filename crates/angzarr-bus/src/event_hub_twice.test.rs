//! The events that a broker brings a handler twice, as the hub tells of them
//! ([`Handler::skipped`]): each message too many once, and none that the hub had asked
//! for (MANAGE-MEASURE-004). A count that is too high sends an operator looking for a
//! fault in his broker that is not there; one that is too low hides one.

use std::time::Duration;

use super::fixture::{Broker, Does, World, LATER};
use super::Answer;

/// Nothing told.
const NONE: [u64; 0] = [];

/// Why (R1, C-2488): a broker that lost the answer, or a sender that sent an event twice,
/// brings what is handled. Nothing is done for it, and it is told of, a copy that cannot
/// be read among them.
// @spec MANAGE-MEASURE-004
#[test]
fn an_event_that_was_handled_already_is_told_of_as_skipped() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 2);
    broker.publish_whole(1, 0);
    broker.publish(1, 1);
    world.run();
    assert_eq!(world.ledger.skipped(1), NONE, "each the first of its event");

    broker.publish_whole(1, 0);
    world.run();
    assert_eq!(world.ledger.skipped(1), [0]);
    broker.publish_damaged(1, 1);
    world.run();
    assert_eq!(world.ledger.skipped(1), [0, 1]);
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1]);
}

/// Why (R2, C-2488): the second message of an event finds the first waiting. The handler
/// has the event once, and one of the two was too many, whenever it comes.
// @spec MANAGE-MEASURE-004
#[test]
fn a_second_message_of_an_event_that_waits_or_is_in_hand_is_told_of() {
    let mut world = World::one_a_call();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 2);
    let gate = world.ledger.waits_on(1);
    broker.publish_whole(1, 0);
    world.run();
    broker.publish_whole(1, 1);
    broker.publish_whole(1, 1);
    world.run();
    assert_eq!(world.ledger.skipped(1), [1], "it waits already");
    broker.publish_whole(1, 0);
    world.run();
    assert_eq!(world.ledger.skipped(1), [1, 0], "it is in hand");
    drop(gate);
    world.run();
    assert_eq!(world.ledger.books_of(1).concat(), [0, 1]);
    assert_eq!(world.ledger.skipped(1), [1, 0], "and that is all");
}

/// Why (R3, C-2488): the handler has read what was missing by the time that its message
/// comes. Nobody sent it twice, but it came to the handler twice, and nothing here can
/// tell the two apart; the page says so.
// @spec MANAGE-MEASURE-004
#[test]
fn an_event_that_was_read_before_it_was_brought_is_told_of() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 2);
    broker.publish_whole(1, 1);
    world.run();
    assert_eq!(world.disk.position(1), 2);
    assert_eq!(world.ledger.skipped(1), NONE);
    broker.publish_whole(1, 0);
    world.run();
    assert_eq!(world.ledger.skipped(1), [0]);
}

/// Why (R4, C-2488): the logic of the second copy ran, which its host tells of as work
/// thrown away. Its message is answered by the next turn, which finds the event handled:
/// told of there too, one event would count twice.
// @spec MANAGE-MEASURE-004
#[test]
fn an_event_that_another_copy_finished_first_is_not_told_of_as_skipped_too() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 1);
    let gate = world.ledger.waits_on(1);
    broker.publish_whole(1, 0);
    world.run();
    world.disk.put(1, 1);
    drop(gate);
    world.run();
    assert_eq!(broker.answers(), [(0, Answer::Done)]);
    assert_eq!(world.ledger.skipped(1), NONE);
}

/// Why (R5, C-2489): what the hub gives back because the event waits comes again, by which
/// time a try of the hub's own has handled it. It was asked for, so nobody brought it
/// twice: a target that is away for an hour would otherwise look like a broker gone mad.
/// So for an event that waits for what it needs, for a person and for a resume; and a
/// second message, which nobody asked for, counts all the same.
// @spec MANAGE-MEASURE-004, BUS-FEED-003
#[test]
fn a_message_that_was_given_back_is_not_told_of_when_it_comes_again() {
    for does in [Does::Away("away"), Does::NeedAway("away")] {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        world.disk.commit(1, 1);
        world.ledger.next_on(1, does);
        broker.publish_whole(1, 0);
        world.run();
        // Too soon, so given back without a try.
        broker.bring_again(0);
        world.run();
        assert_eq!(broker.answers().len(), 2);
        world.pass(Duration::from_secs(1));
        assert_eq!(world.disk.position(1), 1, "the hub's own try");
        broker.bring_again(0);
        world.run();
        assert_eq!(broker.unanswered(), []);
        assert_eq!(world.ledger.skipped(1), NONE);
        broker.publish_whole(1, 0);
        world.run();
        assert_eq!(world.ledger.skipped(1), [0], "nobody asked for this one");
    }
}

/// Why (R5, C-2489): the stream's next events wait behind the one whose target is away, and
/// their messages are given back as they come. The hub's own try handles them all, and then
/// each comes again, as it was asked to.
// @spec MANAGE-MEASURE-004, BUS-FEED-003
#[test]
fn a_message_given_back_because_its_stream_waits_is_not_told_of_when_it_comes_again() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 1);
    // The new event has the stream tried at once.
    (0..2).for_each(|_| world.ledger.next_on(1, Does::Away("away")));
    broker.publish_whole(1, 0);
    world.run();
    world.disk.commit(1, 1);
    let next = broker.publish_whole(1, 1);
    world.run();
    world.pass(Duration::from_secs(2));
    assert_eq!(world.disk.position(1), 2, "the hub's own try");
    for message in [0, next] {
        broker.bring_again(message);
        world.run();
    }
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.ledger.skipped(1), NONE);
}

/// Why (R5, C-2489): a copy that cannot be read says nothing of its event, so it is asked
/// for again. That the event was read and handled meanwhile makes it no message too many.
// @spec MANAGE-MEASURE-004, BUS-FEED-003
#[test]
fn an_unreadable_copy_that_was_given_back_is_not_told_of_when_it_comes_again() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 2);
    let damaged = broker.publish_damaged(1, 0);
    world.run();
    assert_eq!(broker.answers(), [(damaged, LATER)]);
    broker.publish_whole(1, 1);
    world.run();
    assert_eq!(world.disk.position(1), 2);
    broker.bring_again(damaged);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.ledger.skipped(1), NONE);
}

/// Why (R5, C-2489): the same for a dead letter that a person puts back and a stream that
/// he resumes: his act has the event handled, and its message is still under way.
// @spec MANAGE-MEASURE-004, BUS-FEED-003
#[test]
fn what_a_person_has_handled_is_not_told_of_when_its_message_comes() {
    for suspended in [false, true] {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        world.disk.commit(1, 1);
        match suspended {
            true => world.ledger.pause(1, true),
            false => world.ledger.next_on(1, Does::GivesUp("broken")),
        }
        broker.publish_whole(1, 0);
        world.run();
        assert_eq!(broker.answers(), [(0, LATER)]);
        world.ledger.pause(1, false);
        let put_back = hub.put_back(&super::fixture::key(1), 0);
        world.finish(put_back).expect("handled");
        assert_eq!(world.disk.position(1), 1);
        broker.bring_again(0);
        world.run();
        assert_eq!(broker.unanswered(), []);
        assert_eq!(world.ledger.skipped(1), NONE, "suspended: {suspended}");
    }
}

/// Why (R5, C-2489): the tombstone stands for the events that a delete took. Their
/// messages wait for it, and are answered with it: nothing came twice.
// @spec MANAGE-MEASURE-004
#[test]
fn what_a_delete_takes_while_it_waits_is_not_told_of() {
    let mut world = World::one_a_call();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.disk.commit(1, 3);
    let gate = world.ledger.waits_on(1);
    broker.publish(1, 0);
    world.run();
    broker.publish(1, 1);
    broker.publish(1, 2);
    world.disk.delete(1);
    let tombstone = world.disk.head(1) - 1;
    broker.publish(1, tombstone);
    world.run();
    drop(gate);
    world.run();
    assert_eq!(world.disk.position(1), tombstone + 1);
    assert_eq!(broker.unanswered(), []);
    assert_eq!(world.ledger.skipped(1), NONE);
}

/// Why (R5, C-2489): a program's own commits are told of as often as they are made, and
/// many are joined into one turn. They are no messages, and none is too many.
// @spec MANAGE-MEASURE-004
#[test]
fn a_programs_own_commits_that_are_joined_are_not_told_of() {
    let mut world = World::new();
    let hub = world.start(1);
    let gate = world.ledger.waits_on(1);
    world.disk.commit(1, 1);
    world.run();
    for _ in 0..5 {
        world.disk.commit(1, 1);
        super::fixture::tell(&hub, 1, 1);
    }
    drop(gate);
    world.run();
    assert_eq!(world.disk.position(1), 6);
    assert_eq!(world.ledger.skipped(1), NONE);
}

/// Why: a stream that waits for a week has its messages given back each minute. What is
/// remembered of them is forgotten once a broker has had its time to bring them again, or
/// a handler that serves a million streams would keep each for ever.
// @spec MANAGE-MEASURE-004
#[test]
fn a_message_that_comes_long_after_it_was_asked_for_counts_as_any_other() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    for root in [1, 2] {
        world.disk.commit(root, 1);
    }
    world.ledger.next_on(1, Does::Away("away"));
    broker.publish_whole(1, 0);
    world.run();
    world.pass(Duration::from_secs(24 * 60 * 60));
    // Another stream's turn has it forgotten.
    broker.publish_whole(2, 0);
    world.run();
    broker.bring_again(0);
    world.run();
    assert_eq!(world.ledger.skipped(1), [0]);
}
