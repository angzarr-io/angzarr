//! Several copies of a handler, each a process with a hub of its own, compete for
//! its events over one position store (BUS-ORDER-004). A test gives each copy its
//! messages by hand, so that both are at one event exactly when it says so. What
//! may never happen: an event is lost, the position goes back or past an event
//! nobody handled, or the slower copy's outcome is saved over the faster one's.

use super::fixture::{key, Broker, Does, World, LATER};
use super::{Answer, Turned};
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
    first.pass(std::time::Duration::from_secs(60));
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
