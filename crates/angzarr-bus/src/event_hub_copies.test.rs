//! Several copies of a handler, each a process with a hub of its own, compete for
//! its events over one position store (BUS-ORDER-004). A test gives each copy its
//! messages by hand, so that both are at one event exactly when it says so. What
//! may never happen: an event is lost, the position goes back or past an event
//! nobody handled, or the slower copy's outcome is saved over the faster one's.

use std::time::Duration;

use angzarr_ports::Touched;

use super::fixture::{event, key, ledger, Attached, Broker, Does, Ledger, World, LATER};
use super::{Answer, Hub, Turned};
use crate::component::Deadline;

/// Two copies, the handler of both at 5 on the ledger of root 1, which has the events
/// 5 and 6.
fn two() -> (World, World) {
    let first = World::one_a_call();
    first.disk.commit(1, 7);
    first.disk.put(1, 5);
    let second = first.copy();
    (first, second)
}

/// Why (C-2365, ruling 607): a broker shares a stream's events out between the
/// copies, so one is brought 6 while another is still at 5. It may not hand out 6
/// first, and cannot know whether the other lives; so it hands out 5 itself. The
/// slow one's outcome is then dropped: saved, the position would be put back to 6.
/// Its message is done all the same, for its event is handled.
#[test]
fn a_copy_brought_a_later_event_handles_the_one_another_is_at_and_that_one_saves_nothing() {
    let (mut first, mut second) = two();
    let (one, other) = (Broker::new(&first.disk), Broker::new(&first.disk));
    let (hub, hub_of_second) = (first.start_fed(1), second.start_fed(1));
    let _attached = first.attach(&hub, &one);
    let _attached_second = second.attach(&hub_of_second, &other);
    let finish = first.ledger.waits_on(1);
    one.publish_whole(1, 5);
    first.run();
    assert_eq!(first.ledger.books_of(1), [[5]], "it is at it");

    other.publish_whole(1, 6);
    second.run();
    assert_eq!(second.ledger.books_of(1), [[5], [6]]);
    assert_eq!(first.disk.position(1), 7);
    assert_eq!(other.unanswered(), []);

    drop(finish);
    first.run();
    assert_eq!(first.disk.position(1), 7, "nothing of the first is saved");
    assert_eq!(first.ledger.books_of(1), [[5]], "and it goes on from there");
    assert_eq!(one.answers(), [(0, Answer::Done)]);
}

/// Why (C-2368, ruling 607): both copies are at 5. One handles it, and it fails for
/// good in the other. A dead letter kept then would say that a handled event waits for
/// a person, and the stream would stand at it. Whichever way the failing copy falls
/// behind: before it writes, or within its write.
#[test]
fn an_event_that_failed_in_one_copy_and_was_handled_by_another_leaves_no_letter() {
    for in_the_write in [false, true] {
        let (mut first, mut second) = two();
        let (one, other) = (Broker::new(&first.disk), Broker::new(&first.disk));
        let (hub, hub_of_second) = (first.start_fed(1), second.start_fed(1));
        let _attached = first.attach(&hub, &one);
        let _attached_second = second.attach(&hub_of_second, &other);
        let (fail, failing) = futures_channel::oneshot::channel();
        let does = match in_the_write {
            true => Does::GivesUpInTheWrite(failing, "bad-event"),
            false => Does::WaitsAndGivesUp(failing, "bad-event"),
        };
        first.ledger.next_on(1, does);
        one.publish_whole(1, 5);
        first.run();
        other.publish_whole(1, 5);
        second.run();
        assert_eq!(first.disk.position(1), 6);

        fail.send(()).expect("it is at it");
        first.run();
        assert_eq!(first.disk.letter(1), None);
        assert_eq!(first.disk.position(1), 6);
        assert_eq!(one.answers(), [(0, Answer::Done)]);
        assert_eq!(other.answers(), [(0, Answer::Done)]);
    }
}

/// Why (ruling 607): the order the other way round. The letter is kept first, and
/// the other copy then handles the event: its write takes the letter with it, or
/// it would say for ever that a handled event failed. The failing copy asked for the
/// event again, and is told by the position that it is done.
#[test]
fn an_event_given_up_by_one_copy_and_then_handled_by_another_keeps_no_letter() {
    let (mut first, mut second) = two();
    let (one, other) = (Broker::new(&first.disk), Broker::new(&first.disk));
    let (hub, hub_of_second) = (first.start_fed(1), second.start_fed(1));
    let _attached = first.attach(&hub, &one);
    let _attached_second = second.attach(&hub_of_second, &other);
    let finish = second.ledger.waits_on(1);
    other.publish_whole(1, 5);
    second.run();
    first.ledger.next_on(1, Does::GivesUp("bad-event"));
    one.publish_whole(1, 5);
    first.run();
    assert_eq!(one.answers(), [(0, LATER)]);
    assert!(first.disk.letter(1).is_some());

    drop(finish);
    second.run();
    assert_eq!((first.disk.position(1), first.disk.letter(1)), (6, None));
    first.pass(PAUSE);
    one.bring_again(0);
    first.run();
    assert_eq!(one.unanswered(), []);
    assert_eq!(first.ledger.books_of(1), [[5]], "it is not tried again");
}

/// Why (C-2369): nobody tells a copy that another is gone. The broker gives it what
/// the dead one had no answer for, and that is all it takes: no later event of the
/// stream, and no look at the store.
#[test]
fn what_a_copy_had_not_finished_when_it_ended_is_handled_by_another() {
    let (mut first, mut second) = two();
    let broker = Broker::new(&first.disk);
    let hub = first.start_fed(1);
    let attached = first.attach(&hub, &broker);
    let _at_it = first.ledger.waits_on(1);
    broker.publish_whole(1, 5);
    first.run();
    assert_eq!(first.ledger.books_of(1), [[5]], "it is at it");
    drop((first, hub, attached));

    let hub = second.start_fed(1);
    let _attached = second.attach(&hub, &broker);
    second.run();
    assert_eq!(second.ledger.books_of(1), [[5]]);
    assert_eq!(second.disk.position(1), 6);
    assert_eq!(second.disk.reads(), []);
    assert_eq!(broker.unanswered(), []);
}

/// Why (ruling 607): somebody calls one copy for an event, and another handles it
/// meanwhile. The caller asked whether it is handled, and it is: what lost was the
/// call's own work, not the event.
#[test]
fn a_call_that_lost_its_event_to_another_copy_is_told_that_it_is_handled() {
    let (mut first, mut second) = two();
    let hub = first.start_fed(1);
    let finish = first.ledger.waits_on(1);
    let called = first
        .pool
        .spawn_watched(hub.call(&key(1), 6, Deadline::NONE));
    first.run();
    let hub_of_second = second.start_fed(1);
    let turned = second.called(&hub_of_second, 1, 7);
    assert_eq!(turned, Turned::To { next: 7 });

    drop(finish);
    first.run();
    let called = called.take().expect("answered").expect("by the handler");
    assert_eq!(called.turned, Turned::To { next: 7 });
    assert_eq!(first.ledger.books_of(1), [[5]]);
}

/// How long a stream that stopped waits for its next try.
const PAUSE: Duration = Duration::from_secs(60);

/// One of two copies on one consumer, whose handler gives up the event 5 of root 1 as often
/// as it is handed it, and only that one is there.
struct Failing {
    world: World,
    hub: Hub<Ledger>,
    _attached: Attached,
}

impl Failing {
    fn of(world: World, broker: &std::sync::Arc<Broker>) -> Failing {
        (0..100).for_each(|_| world.ledger.next_on(1, Does::GivesUp("bad-event")));
        let hub = world.start_fed(1);
        let attached = world.attach(&hub, broker);
        Failing {
            world,
            hub,
            _attached: attached,
        }
    }

    /// The copy takes whatever the broker has: how often it has tried by then.
    fn tries(&mut self) -> usize {
        self.world.run();
        self.world.ledger.books_of(1).len()
    }
}

/// Two copies on one consumer, and the event 5 given up by the first and 6 brought to the
/// second, which has tried 5 itself. The messages carry their events if they are `whole`.
fn both_stopped(whole: bool) -> ([Failing; 2], std::sync::Arc<Broker>) {
    let (first, second) = two();
    let broker = Broker::new(&first.disk);
    let mut copies = [Failing::of(first, &broker), Failing::of(second, &broker)];
    copies
        .iter_mut()
        .for_each(|copy| assert_eq!(copy.tries(), 0));
    for (copy, sequence) in copies.iter_mut().zip([5, 6]) {
        match whole {
            true => broker.publish_whole(1, sequence),
            false => broker.publish(1, sequence),
        };
        assert_eq!(copy.tries(), 1, "it knows of no other's");
    }
    (copies, broker)
}

/// Why (ruling 634): the consumer brings a stream's messages to whichever copy has room, so
/// each is brought in time what only the other had. That is nothing new: taken for it, the
/// event that fails is tried again with each, and so are what its handler does outside, the
/// alert and the write of its dead letter. Each copy tries once in each pause, and no more.
#[test]
fn what_another_copy_gave_back_causes_no_try_before_the_pause_is_over() {
    let (mut copies, broker) = both_stopped(true);
    for tries in 1..=4 {
        for (copy, message) in [(0, 1), (1, 0), (0, 0), (1, 1), (0, 1), (1, 0)] {
            broker.bring_again(message);
            assert_eq!(copies[copy].tries(), tries, "one a pause");
        }
        copies[0].world.time.pass(PAUSE);
    }
}

/// Why (ruling 634): the messages of one stream were given back together, and are back
/// together. One comes as the dead letter that the other caused is being written, too late to be
/// let go with it. It had waited already, so it causes no second try right behind the first.
#[test]
fn of_two_that_come_back_together_the_later_causes_no_second_try() {
    for whole in [true, false] {
        let ([mut first, _second], broker) = both_stopped(whole);
        first.world.time.pass(PAUSE);
        let (fail, failing) = futures_channel::oneshot::channel();
        let does = Does::GivesUpInTheWrite(failing, "bad-event");
        first.world.ledger.first_on(1, does);
        broker.bring_again(0);
        assert_eq!(first.tries(), 2, "it is at it");
        broker.bring_again(1);
        first.world.run();
        fail.send(()).expect("it is at it");
        assert_eq!(first.tries(), 2, "whole: {whole}");
        assert_eq!(broker.answers()[2..], [(0, LATER), (1, LATER)]);
    }
}

/// Why (ruling 634): a message is kept first, and its stream told of after. The turn that
/// another one caused can end between the two: it settles the message, and the stream is then
/// told of an event that was given back. That is a second try half a millisecond after the first.
#[test]
fn a_stream_told_of_late_for_a_message_that_was_given_back_is_not_tried_again() {
    let ([mut first, _second], _broker) = both_stopped(true);
    let late = Touched::wrote(ledger(1), &[event(5)]);
    first.hub.told(late.clone());
    assert_eq!(first.tries(), 1, "before the pause is over");

    first.world.time.pass(PAUSE);
    first.hub.told(late);
    assert_eq!(first.tries(), 2, "it is due");
}

/// Why: whoever cannot say whether a save landed has the stream looked at, and knows of no
/// event there. If one was saved it is new, and new events do not wait for the next try.
#[test]
fn a_stream_that_waits_is_looked_at_for_whoever_knows_of_no_event() {
    let ([mut first, _second], _broker) = both_stopped(true);
    first.hub.told(Touched::at(ledger(1), 0));
    assert_eq!(first.tries(), 2);
}

/// Why (ruling 634): an event that is recorded while its stream waits has it tried at once,
/// whatever the messages that wait have caused.
#[test]
fn a_new_event_causes_a_try_in_the_copy_that_is_brought_it() {
    let ([mut first, mut second], broker) = both_stopped(true);
    first.world.disk.commit(1, 2);
    for (copy, sequence) in [(&mut second, 7), (&mut first, 8)] {
        broker.publish_whole(1, sequence);
        assert_eq!(copy.tries(), 2, "it is new");
    }
}

/// Why (ruling 634): a copy dies with a message that it had not looked at, and the other,
/// whose stream waits, is brought it. Nobody can tell it from one that was given back, so it
/// waits with the stream; and no longer than for the stream's next try, which is this copy's
/// own though no other message of the stream is left.
#[test]
fn what_a_copy_that_died_never_tried_waits_for_one_pause_at_most() {
    let ([mut first, second], broker) = both_stopped(true);
    first.world.disk.commit(1, 1);
    let untried = broker.publish_whole(1, 7);
    broker.is_sent(untried);
    drop(second);
    assert_eq!(first.tries(), 1);

    broker.bring_again(untried);
    first.world.time.pass(PAUSE / 4);
    assert_eq!(first.tries(), 1, "the stream waits");
    first.world.time.pass(PAUSE);
    broker.bring_again(untried);
    assert_eq!(first.tries(), 2);
}

/// Why: whoever cannot say whether a save landed is promised a look. While all instances are
/// busy it waits with whatever else the stream is told of, a late word of an event that was
/// let go among it, and that makes it no less of a look: with nobody else to tell of the event,
/// it would wait for the stream's next one, or for a person.
#[test]
fn a_look_that_waits_with_a_late_word_of_what_was_let_go_is_still_made_at_once() {
    for late_word_first in [true, false] {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        world.disk.commit(1, 1);
        world.ledger.next_on(1, Does::GivesUp("bad-event"));
        broker.publish_whole(1, 0);
        world.run();
        assert_eq!(world.ledger.books_of(1), [[0]], "given up, and it waits");

        world.disk.commit(2, 1);
        let busy = world.ledger.waits_on(2);
        hub.told(Touched::wrote(ledger(2), &[event(0)]));
        world.run();
        assert_eq!(world.ledger.books_of(2), [[0]], "the one instance has it");
        world.disk.commit(1, 1);
        let mut words = [
            Touched::wrote(ledger(1), &[event(0)]),
            Touched::at(ledger(1), 0),
        ];
        if !late_word_first {
            words.reverse();
        }
        words.into_iter().for_each(|word| hub.told(word));
        world.run();
        assert_eq!(world.ledger.books_of(1), [[0]], "no instance is free");

        busy.send(()).expect("it is at it");
        world.run();
        let said = format!("the late word first: {late_word_first}");
        assert_eq!(world.disk.position(1), 2, "{said}");
    }
}

/// Why: the save that nobody can say the outcome of may land while the event before it is
/// being given up, after the step read the store. The look asked for then is one of its own:
/// let go with the event, nobody would find what was saved. With a broker's feed the stream
/// waits by then, and without one it does not.
#[test]
fn a_look_asked_for_while_an_event_is_given_up_is_made_after_it() {
    for (fed, late_word) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        let hub = world.start_fed(1);
        let _attached = fed.then(|| world.attach(&hub, &broker));
        world.disk.commit(1, 1);
        let (fail, failing) = futures_channel::oneshot::channel();
        let does = Does::GivesUpInTheWrite(failing, "bad-event");
        world.ledger.next_on(1, does);
        let word = Touched::wrote(ledger(1), &[event(0)]);
        hub.told(word.clone());
        world.run();
        assert_eq!(world.ledger.books_of(1), [[0]], "it is at it");

        world.disk.commit(1, 1);
        hub.told(Touched::at(ledger(1), 0));
        if late_word {
            hub.told(word);
        }
        world.run();
        assert_eq!(world.ledger.books_of(1), [[0]], "it is at it still");
        fail.send(()).expect("it is at it");
        world.run();
        let said = format!("a feed: {fed}, a late word: {late_word}");
        assert_eq!(world.disk.position(1), 2, "{said}");
    }
}
