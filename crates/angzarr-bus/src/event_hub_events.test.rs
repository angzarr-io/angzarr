//! An event comes with its message (BUS-FEED-004, ruling 442): a handler is
//! given what the commit or the message brought, and the store is asked for the
//! events missing before it alone. Every test here counts the reads of events
//! that the hub made, in a build with `purge` as in one without.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::Future;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::{CommitNotify as _, CommitSignal, Follower, StoreError, Touched};
use angzarr_proto::v1::{Cover, EventPage, Uuid};
use futures_channel::oneshot;

use super::fixture::{event, failure, key, Broker, Does, Seen, World};
use super::{Answer, AnyFeed, Brought, Feed, Hub, Notice, Turned};
use crate::component::fixture::poll_once;
use crate::component::local_pool::locked;
use crate::component::Deadline;

const SECOND: Duration = Duration::from_secs(1);

/// Bytes of which three events fit in what is held in memory, and no fourth.
const LARGE: usize = 300 << 10;

/// `world`, its handler at 5 on the ledger of root 1, which has `count` events
/// nobody was told of, and the hub, started.
fn standing(world: &World, count: u64) -> Hub<super::fixture::Ledger> {
    world.disk.commit(1, count);
    world.disk.put(1, 5);
    world.start(1)
}

/// Both kinds of handler: one that takes books, and one event a call.
fn kinds() -> [World; 2] {
    [World::new(), World::one_a_call()]
}

/// None of the store's events was read.
const NOTHING: [Vec<u64>; 0] = [];

// ----------------------------------------------------- the normal path

/// Why (C-2295): the normal path. Asked for every event by every handler, the
/// store would be swamped as either grows.
#[test]
fn an_event_is_given_as_it_came_with_no_read() {
    for mut world in kinds() {
        let _hub = standing(&world, 5);
        world.disk.commit(1, 1);
        world.run();
        assert_eq!(world.ledger.books_of(1), [[5]]);
        assert_eq!(world.disk.position(1), 6);
        assert_eq!(world.disk.read_of(1), NOTHING);
    }
}

/// Why (C-2295): what comes while the handler is busy waits in memory, every
/// event of it and not the first alone.
#[test]
fn events_that_come_while_the_handler_is_busy_wait_in_memory() {
    for mut world in kinds() {
        let gate = world.ledger.waits_on(1);
        let _hub = standing(&world, 5);
        for _ in 0..3 {
            world.disk.commit(1, 1);
            world.run();
        }
        assert_eq!(world.ledger.books_of(1), [[5]], "it is busy");
        drop(gate);
        world.run();
        assert_eq!(world.ledger.books_of(1).concat(), [5, 6, 7]);
        assert_eq!(world.disk.read_of(1), NOTHING);
    }
}

/// Why (C-2295): events nobody told of are found by the one that came after
/// them. Those are read, and the one that came is not read again.
#[test]
fn the_events_missing_before_the_one_that_came_are_read_and_it_is_not() {
    for mut world in kinds() {
        let _hub = standing(&world, 7);
        world.disk.commit(1, 1);
        world.run();
        assert_eq!(world.ledger.books_of(1).concat(), [5, 6, 7]);
        assert_eq!(world.disk.read_of(1).concat(), [5, 6]);
    }
}

/// Why (C-2295): a broker, and two commits at once, tell of events in any order.
/// What follows on is given in order whatever came first, and an event whose
/// predecessor is still on its way is not given before it, nor twice when it
/// comes.
#[test]
fn events_told_of_out_of_order_are_given_in_order_and_once() {
    for (together, read) in [(true, vec![]), (false, vec![6])] {
        let mut world = World::new();
        let broker = Broker::new(&world.disk);
        let mut busy = Some(world.ledger.waits_on(1));
        world.disk.commit(1, 8);
        world.disk.put(1, 5);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        for sequence in [5, 7] {
            broker.publish_whole(1, sequence);
            world.run();
        }
        if !together {
            drop(busy.take());
            world.run();
        }
        broker.publish_whole(1, 6);
        world.run();
        drop(busy);
        world.run();
        assert_eq!(broker.unanswered(), []);
        assert_eq!(world.ledger.books_of(1).concat(), [5, 6, 7]);
        let was_read = world.disk.read_of(1).concat();
        assert_eq!(was_read, read, "together: {together}");
    }
}

/// Why (C-2295): a broker delivers twice. Of an event behind the handler there
/// is nothing to give, and nothing to ask the store.
#[test]
fn an_event_that_comes_once_more_is_dropped_with_no_read() {
    let mut world = World::new();
    let broker = Broker::new(&world.disk);
    world.disk.commit(1, 5);
    world.disk.put(1, 5);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.publish_whole(1, 4);
    world.run();
    assert_eq!(broker.unanswered(), []);
    assert!(world.ledger.books_of(1).is_empty());
    assert_eq!(world.disk.read_of(1), NOTHING);
}

/// Why: a caller that waits for a read model calls beside its commit. The call
/// is the event's first turn, for its answer is the caller's, and the event is
/// there: a synchronous command must not cost a read for each projector.
#[test]
fn a_call_beside_its_commit_is_given_the_commits_event() {
    for mut world in kinds() {
        let hub = standing(&world, 5);
        world.run();
        world.disk.commit(1, 1);
        let mut called = hub.call(&key(1), 6, Deadline::NONE);
        assert!(poll_once(&mut called).is_pending());
        let called = world.finish(called).expect("answered");
        assert_eq!(called.answer, Some(6), "its own turn");
        assert_eq!(world.ledger.books_of(1), [[5]]);
        assert_eq!(world.disk.read_of(1), NOTHING);
    }
}

/// Why (C-2288): a target that is away for an hour must not have the store
/// asked for the event at each attempt.
#[test]
fn an_event_tried_again_is_given_as_it_came() {
    let mut world = World::new();
    for _ in 0..3 {
        world.ledger.next_on(1, Does::Away("target-away"));
    }
    let _hub = standing(&world, 5);
    world.disk.commit(1, 1);
    world.run();
    world.pass(SECOND);
    world.disk.commit(1, 1);
    world.pass(2 * SECOND);
    world.pass(4 * SECOND);
    assert_eq!(world.ledger.books_of(1).len(), 4);
    assert_eq!(world.disk.position(1), 7);
    assert_eq!(world.disk.read_of(1), NOTHING);
}

// ------------------------------------------------------- given up

/// Why (C-2296, ruling 459): once an event is a dead letter nobody needs what
/// waits behind it, and a letter can stand for weeks. The hub lets it go, those
/// that came before the turn and during it: they are neither given nor read,
/// and start no second round of tries. The stream's next event shows them
/// missing.
#[test]
fn what_waits_behind_a_dead_letter_is_let_go_and_read_with_the_next_event() {
    for during in [false, true] {
        for mut world in kinds() {
            let (open, gate) = oneshot::channel();
            let mut busy = Some(world.ledger.waits_on(2));
            (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
            let _hub = standing(&world, 5);
            world.disk.commit(2, 1);
            world.run();
            world.disk.commit(1, 1);
            if during {
                drop(busy.take());
                world.run();
                assert_eq!(world.ledger.books_of(1), [[5]], "it is busy");
            }
            for _ in 0..2 {
                world.disk.commit(1, 1);
                world.run();
            }
            drop(busy);
            open.send(()).expect("it waits, or will");
            world.run();
            assert_eq!(world.disk.position(1), 5);
            assert!(world.disk.letter(1).is_some());
            assert_eq!(world.ledger.books_of(1).len(), 1, "one round of tries");
            assert_eq!(world.disk.read_of(1), NOTHING);

            world.disk.commit(1, 1);
            world.run();
            let given = world.ledger.books_of(1)[1..].concat();
            assert_eq!(given, [5, 6, 7, 8]);
            assert_eq!(world.disk.read_of(1).concat(), [5, 6, 7]);
        }
    }
}

/// Why (C-1158): the letter of an event is there, and the stream's next event
/// comes before the hub knows that the turn is over. It is the next event all
/// the same: let go with what waited before the letter, it would leave the
/// failed one standing until yet another comes, if one does.
#[test]
fn an_event_that_comes_as_the_letter_is_written_has_the_failed_one_tried_again() {
    for mut world in kinds() {
        let (open, gate) = oneshot::channel();
        (world.ledger).next_on(1, Does::GivesUpInTheWrite(gate, "bad-event"));
        let _hub = standing(&world, 5);
        world.disk.commit(1, 1);
        world.run();
        world.disk.commit(1, 1);
        world.run();
        open.send(()).expect("it waits");
        world.run();
        assert_eq!(world.ledger.books_of(1)[1..].concat(), [5, 6]);
        assert_eq!(world.disk.position(1), 7);
        assert_eq!(world.disk.letter(1), None);
    }
}

/// Why (C-2296, C-1485): an event that comes while an earlier one is tried is let
/// go when that fails for good, whoever waits for it. Its caller is told of the
/// failure by the turn that met it: a turn of its own would be a second round of
/// tries of the same event.
#[test]
fn a_call_for_an_event_let_go_is_answered_by_the_failure() {
    let mut world = World::one_a_call();
    let (open, gate) = oneshot::channel();
    (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
    let hub = standing(&world, 5);
    world.disk.commit(1, 1);
    world.run();
    world.disk.commit(1, 1);
    let called = hub.call(&key(1), 7, Deadline::NONE);
    let called = world.pool.spawn_watched(called);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    let called = called.take().expect("answered").expect("by the step");
    assert_eq!(called.turned, Turned::Stopped(failure("bad-event")));
    assert_eq!(world.ledger.books_of(1), [[5]]);
}

/// Why (ruling 476): the dead letter's event whose message is sent a second time is
/// given alone and settles the dead letter. Those that were
/// let go behind it come with the stream's next event, each once: the hub
/// remembers nothing of them, not even that there are any.
#[test]
fn an_event_that_comes_again_after_its_letter_is_given_alone() {
    for mut world in kinds() {
        world.ledger.next_on(1, Does::GivesUp("bad-event"));
        world.disk.commit(1, 8);
        world.disk.put(1, 5);
        let told = CommitSignal::new();
        let hub = world.start_with(1, told.follow(), &world.disk);
        let wrote = |pages: &[EventPage]| Touched::wrote(key(1).cover().clone(), pages);
        told.wrote(&[wrote(&[event(5), event(6), event(7)])]);
        world.run();
        assert!(world.disk.letter(1).is_some());
        assert_eq!(holds(&hub), (0, 0));

        let again = world.ledger.books_of(1).len();
        told.wrote(&[wrote(&[event(5)])]);
        world.run();
        assert_eq!(world.ledger.books_of(1)[again..], [[5]]);
        assert_eq!(world.disk.letter(1), None);
        assert_eq!(world.disk.position(1), 6);

        world.disk.commit(1, 1);
        told.wrote(&[wrote(&[event(8)])]);
        world.run();
        let books = world.ledger.books_of(1)[again..].concat();
        assert_eq!(books, [5, 6, 7, 8]);
    }
}

// -------------------------------------------------------- the limit

/// Why (C-2297): the memory for what waits has a limit, whoever holds it when
/// it is reached: the store's list of what a hub has not taken yet, or the
/// hub's own. What it dropped is read, that alone, and every event is given
/// once and in order.
#[test]
fn what_does_not_fit_in_memory_is_read_and_that_alone() {
    for taken in [false, true] {
        for mut world in kinds() {
            let gate = world.ledger.waits_on(1);
            let _hub = standing(&world, 5);
            world.disk.commit(1, 1);
            world.run();
            for _ in 0..5 {
                world.disk.commit_large(1, LARGE);
                if taken {
                    world.run();
                }
            }
            drop(gate);
            world.run();
            let given = world.ledger.books_of(1).concat();
            assert_eq!(given, [5, 6, 7, 8, 9, 10], "taken: {taken}");
            assert_eq!(world.disk.read_of(1).concat(), [9, 10], "taken: {taken}");
        }
    }
}

/// Why (C-2297): the limit is for what waits, not for what ever came. A handler
/// that keeps up would else read the store for every event past the first
/// megabyte of its life.
#[test]
fn there_is_room_again_once_events_are_handled() {
    let mut world = World::new();
    let _hub = world.start(1);
    for _ in 0..12 {
        world.disk.commit_large(1, LARGE);
        world.run();
    }
    assert_eq!(world.ledger.books_of(1).concat().len(), 12);
    assert_eq!(world.disk.read_of(1), NOTHING);
}

// ------------------------------------------- the position, every time

/// Why (ruling 443): events wait in memory, the position does not. One that
/// another copy or a person moved holds at the next event: what it went past is
/// not given, and what it was put back before is read. So is the event whose
/// write was refused, if it is given again: the store may not have it any more.
/// Those behind it are not.
#[test]
fn a_position_moved_meanwhile_holds_at_the_next_event() {
    for (moved, given, read) in [
        (7, vec![5, 7], vec![]),
        (3, vec![5, 3, 4, 5, 6, 7], vec![3, 4, 5]),
    ] {
        for mut world in kinds() {
            let gate = world.ledger.waits_on(1);
            let _hub = standing(&world, 5);
            for _ in 0..3 {
                world.disk.commit(1, 1);
                world.run();
            }
            world.disk.put(1, moved);
            drop(gate);
            world.run();
            assert_eq!(world.ledger.books_of(1).concat(), given);
            assert_eq!(world.disk.position(1), 8);
            assert_eq!(world.disk.read_of(1).concat(), read);
        }
    }
}

/// Why (ruling 443): a person stops a handler because of what it does. The
/// events that wait in memory are not given once he has; and once he is done with
/// it, somebody telling of the stream has every one of them given.
#[test]
fn a_suspension_set_meanwhile_holds_at_the_next_event() {
    for mut world in kinds() {
        let gate = world.ledger.waits_on(1);
        let hub = standing(&world, 5);
        for _ in 0..3 {
            world.disk.commit(1, 1);
            world.run();
        }
        world.ledger.pause(1, true);
        drop(gate);
        world.run();
        assert_eq!(world.ledger.books_of(1), [[5]]);

        world.ledger.pause(1, false);
        assert_eq!(world.called(&hub, 1, 8), Turned::To { next: 8 });
        assert_eq!(world.ledger.books_of(1).concat(), [5, 6, 7]);
    }
}

// ------------------------------------------------------ interleavings

/// Why: a caller that leaves has its turn dropped wherever it is. The events it
/// was given are still owed, and are still there: given again, in order, and
/// not read.
#[test]
fn events_whose_turn_was_dropped_are_given_again() {
    for mut world in kinds() {
        let hub = standing(&world, 5);
        world.run();
        let _gate = world.ledger.waits_on(1);
        world.disk.commit(1, 2);
        let mut called = hub.call(&key(1), 7, Deadline::NONE);
        assert!(poll_once(&mut called).is_pending());
        world.run();
        assert_eq!(world.disk.position(1), 5, "it is busy");
        drop(called);
        world.run();
        assert_eq!(world.ledger.books_of(1)[1..].concat(), [5, 6]);
        assert_eq!(world.disk.read_of(1), NOTHING);
    }
}

/// Why: a stream deleted while its events wait in memory. They are gone, the
/// tombstone stands for them, and what the hub still holds of them must not be
/// given after it.
#[test]
fn a_deleted_streams_waiting_events_are_let_go_for_its_tombstone() {
    for mut world in kinds() {
        let gate = world.ledger.waits_on(1);
        let _hub = standing(&world, 5);
        for _ in 0..3 {
            world.disk.commit(1, 1);
            world.run();
        }
        world.disk.delete(1);
        world.disk.commit(1, 1);
        world.run();
        drop(gate);
        world.run();
        assert_eq!(world.ledger.books_of(1).concat(), [5, 8, 9]);
        assert_eq!(world.disk.position(1), 10);
        assert_eq!(world.disk.read_of(1), NOTHING);
    }
}

/// Why: a stream deleted between the message and its event's turn, before the
/// hub heard of the delete. The handler may be given the event once more, and is
/// then given the delete; no letter is kept of an event that is gone, and the
/// position ends past the tombstone.
#[test]
fn a_stream_deleted_under_a_step_leaves_no_letter_and_ends_at_its_tombstone() {
    for fails in [false, true] {
        let mut world = World::one_a_call();
        let (open, gate) = oneshot::channel();
        world.ledger.next_on(
            1,
            match fails {
                true => Does::WaitsAndGivesUp(gate, "bad-event"),
                false => Does::Waits(gate),
            },
        );
        let _hub = standing(&world, 5);
        world.disk.commit(1, 2);
        world.run();
        world.disk.delete(1);
        open.send(()).expect("it waits");
        world.run();
        world.pass(SECOND);
        assert_eq!(world.ledger.books_of(1), [[5], [7]], "fails: {fails}");
        assert_eq!(world.disk.position(1), 8);
        assert_eq!(world.disk.letter(1), None);
    }
}

/// Why (C-1464): what is kept for the handler on a stream goes with the stream.
/// A position saved for an event that the hub knows to be deleted would say that it
/// was handled; the handler goes on from the delete.
#[test]
fn a_step_whose_stream_the_hub_heard_deleted_saves_nothing() {
    let mut world = World::one_a_call();
    let (open, gate) = oneshot::channel();
    let (goes_on, at_the_delete) = oneshot::channel();
    world.ledger.next_on(1, Does::Waits(gate));
    world.ledger.next_on(1, Does::Waits(at_the_delete));
    let _hub = standing(&world, 5);
    world.disk.commit(1, 2);
    world.run();
    world.disk.delete(1);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    assert_eq!(world.ledger.books_of(1), [[5], [7]]);
    assert_eq!(world.disk.position(1), 5, "nothing saved");
    goes_on.send(()).expect("it waits");
    world.run();
    assert_eq!(world.disk.position(1), 8);
}

/// Why: a delete leaves the tombstone of an earlier one, which is handled as any
/// event is. Refused as what was deleted is, it would be given for ever to a handler
/// that a person put back before it.
#[test]
fn a_tombstone_counts_as_handled_though_the_stream_was_deleted_again() {
    let mut world = World::one_a_call();
    let (open, gate) = oneshot::channel();
    let (goes_on, last) = oneshot::channel();
    let _hub = standing(&world, 5);
    for does in [Does::Waits(gate), Does::StopsAt(8), Does::Waits(last)] {
        world.ledger.next_on(1, does);
    }
    world.disk.delete(1);
    world.run();
    world.disk.commit(1, 1);
    world.disk.delete(1);
    world.disk.commit(1, 2);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    world.disk.put(1, 5);
    goes_on.send(()).expect("it waits");
    world.run();
    assert_eq!(
        world.ledger.books_of(1),
        [[5], [7], [8], [5], [7], [8], [9]]
    );
    assert_eq!(world.disk.position(1), 10);
}

/// Why: the streams share the memory and nothing else. One that is held keeps
/// its events, and the others are given theirs.
#[test]
fn a_held_streams_events_are_no_others() {
    let mut world = World::new();
    world.ledger.next_on(1, Does::Away("target-away"));
    let _hub = world.start(1);
    world.disk.commit(1, 2);
    world.disk.commit(2, 3);
    world.run();
    world.pass(SECOND);
    let of = |root| world.ledger.books_of(root).concat();
    assert_eq!((of(1), of(2)), (vec![0, 1, 0, 1], vec![0, 1, 2]));
    assert!(world.disk.reads().is_empty());
}

// ------------------------------------------- an event that may be given again

/// Why (C-2252, ruling 528): a handler must know when what it does for an event
/// may have been done before a crash, and is not to look for it each time. What
/// came with its message is new. What was read may not be.
#[test]
fn an_event_may_be_again_where_it_was_read_and_not_where_it_came() {
    let mut world = World::one_a_call();
    let _hub = standing(&world, 7);
    for _ in 0..2 {
        world.disk.commit(1, 1);
        world.run();
    }
    assert_eq!(world.ledger.books_of(1), [[5], [6], [7], [8]]);
    assert_eq!(world.ledger.again_on(1), [true, true, false, false]);
    assert_eq!(world.disk.read_of(1).concat(), [5, 6]);
}

/// Why (ruling 528): an event that is tried again is given from memory, and its
/// first try may have done half of what it led to.
#[test]
fn an_event_that_is_tried_again_may_be_again_though_nothing_was_read() {
    let mut world = World::one_a_call();
    world.ledger.next_on(1, Does::Away("target-away"));
    let hub = standing(&world, 5);
    world.disk.commit(1, 2);
    world.run();
    world.pass(SECOND);
    assert_eq!(world.ledger.books_of(1), [[5], [5], [6]]);
    assert_eq!(world.ledger.again_on(1), [false, true, false]);
    assert_eq!(world.disk.read_of(1), NOTHING);
    assert_eq!(super::reader::locked(&hub.mail).handed_on(), 0);
}

/// Why (ruling 528): a dead letter's event is given again with its stream's next
/// one, and so is one whose first message comes late, after the hub had read
/// and handed it for a later one's sake: that message carries it.
#[test]
fn an_event_given_up_may_be_again_wherever_it_comes_from() {
    for comes_itself in [false, true] {
        let mut world = World::one_a_call();
        world.ledger.next_on(1, Does::GivesUp("bad-event"));
        let broker = Broker::new(&world.disk);
        world.disk.commit(1, 2);
        let hub = world.start_fed(1);
        let _attached = world.attach(&hub, &broker);
        broker.publish_whole(1, 1);
        world.run();
        assert_eq!(world.ledger.again_on(1), [true], "read for the next one");
        match comes_itself {
            true => {
                // Nothing new: it waits for the next try.
                world.pass(60 * SECOND);
                broker.publish_whole(1, 0)
            }
            false => {
                world.disk.commit(1, 1);
                broker.publish_whole(1, 2)
            }
        };
        world.run();
        assert_eq!(world.ledger.books_of(1)[1], [0]);
        assert!(world.ledger.again_on(1)[1], "comes itself: {comes_itself}");
        assert_eq!(world.disk.letter(1), None);
        assert_eq!(super::reader::locked(&hub.mail).handed_on(), 0);
    }
}

/// Why (rulings 528, 617): behind a broker another copy may have been handed an
/// event before its message comes here for the first time, and a message brought
/// again keeps its event. Neither is anything new to this hub's memory, so whoever
/// sends for one looks for what was done. A hub that nobody shares its events with,
/// as one fed by another process's stream, needs no such look.
#[test]
fn an_event_that_a_broker_brought_may_always_be_again() {
    let mut world = World::one_a_call();
    let broker = Broker::new(&world.disk);
    world.disk.commit(1, 1);
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    broker.publish_whole(1, 0);
    world.fuse.cut(0);
    world.run();
    assert_eq!(world.ledger.again_on(1), [true], "the first time");
    assert_eq!(world.disk.position(1), 0, "it died before its write");

    world.crash();
    let hub = world.start_fed(1);
    let _attached = world.attach(&hub, &broker);
    world.run();
    assert_eq!(world.ledger.again_on(1), [true], "brought again");
    assert_eq!(world.disk.position(1), 1);
    assert_eq!(world.disk.reads(), [], "it kept its event");

    for any in [false, true] {
        let mut world = World::one_a_call();
        world.disk.commit(1, 1);
        let hub = world.start_fed(1);
        let feed = Unanswered(Mutex::new(Some(event(0))));
        let _attached: Box<dyn std::any::Any> = match any {
            false => Box::new(world.pool.spawn_watched(hub.attach(feed))),
            true => Box::new(world.pool.spawn_watched(hub.attach(AnyFeed::new(feed)))),
        };
        world.run();
        assert_eq!(world.ledger.again_on(1), [false], "no broker, {any}");
    }
}

/// Another process's stream of events, with one event of root 1: it expects no
/// answer.
struct Unanswered(Mutex<Option<EventPage>>);

impl Feed for Unanswered {
    type Ticket = Infallible;
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<Infallible>, StoreError> {
        let Some(page) = locked(&self.0).take() else {
            return std::future::pending().await;
        };
        Ok(Brought::Notice(Notice {
            stream: key(1),
            head: page.plain_sequence() + 1,
            pages: vec![page],
            trace: None,
            ticket: None,
        }))
    }

    async fn answer(&self, ticket: Infallible, _: Answer) -> Result<(), StoreError> {
        match ticket {}
    }
}

// ------------------------------------------------ what is over leaves nothing

/// How many streams the hub has an entry of, and the bytes of the events it has.
fn holds(hub: &Hub<super::fixture::Ledger>) -> (usize, usize) {
    super::reader::locked(&hub.mail).holds()
}

/// Why (C-2297): the memory is for what waits. A handler reads thousands of
/// streams, most of them written once: were what it has handled kept until the
/// stream is written again, the store would soon be read for every event.
#[test]
fn an_event_that_is_handled_gives_its_room_back_at_once() {
    for large in [true, false] {
        for mut world in kinds() {
            let hub = world.start(1);
            for n in 1..=if large { 9 } else { 6_000 } {
                let mut id = [0; 16];
                id[..4].copy_from_slice(&u32::to_be_bytes(n));
                let stream = Cover {
                    root: Some(Uuid::from_bytes(id)),
                    ..key(1).cover().clone()
                };
                match large {
                    true => world.disk.commit_large_to(&stream, LARGE),
                    false => world.disk.commit_to(&stream, 1),
                }
                world.run();
            }
            assert_eq!(world.disk.reads(), []);
            assert_eq!(holds(&hub), (0, 0));
        }
    }
}

// -------------------------------------------- a delete that nobody told of

/// Why: a delete can be made where the hub does not hear of it at once: its
/// message is still on the way, or another process made it. The write of the
/// event's letter is then refused. The event is there in memory and nowhere else:
/// given again from there, it would be so without end and without a pause.
/// Whatever began the turn, the store is asked, and the delete found.
#[test]
fn an_event_that_the_store_no_longer_has_is_not_given_again() {
    for (calls, held) in [(false, false), (true, false), (false, true), (true, true)] {
        for mut world in kinds() {
            let broker = Broker::new(&world.disk);
            world.disk.commit(1, 6);
            world.disk.put(1, 5);
            if held {
                world.ledger.next_on(1, Does::Away("target-away"));
            }
            for _ in 0..50 {
                world.ledger.next_on(1, Does::GivesUp("bad-event"));
            }
            let hub = world.start_fed(1);
            let _attached = world.attach(&hub, &broker);
            broker.publish_whole(1, 5);
            if held {
                world.run();
                assert_eq!(world.ledger.books_of(1), [[5]], "away");
            }
            world.disk.delete(1);
            let called = calls.then(|| {
                let mut called = hub.call(&key(1), 6, Deadline::NONE);
                assert!(poll_once(&mut called).is_pending());
                world.pool.spawn_watched(called)
            });
            world.run();
            world.pass(SECOND);
            let books = world.ledger.books_of(1).concat();
            let given = books.iter().filter(|sequence| **sequence == 5).count();
            // A call goes first, before its message is taken: it asks the store.
            let times = usize::from(held) + usize::from(held || !calls);
            assert_eq!(given, times, "calls: {calls}, held: {held}");
            assert_eq!(books.get(given), Some(&6), "the delete, next");
            assert!(called.is_none_or(|called| called.take().is_some()));
        }
    }
}

// ------------------------------------------ what a call says and does not say

/// Why (C-2296, C-1485): a call takes several turns where it asks for several
/// events. One that comes between two of them waits behind the next, and is let
/// go when that fails: it had come before its tries began. Taken for the stream's
/// next event, it would have the failed one tried a second time at once.
#[test]
fn an_event_that_comes_between_two_turns_of_a_call_is_let_go_with_the_second() {
    let mut world = World::one_a_call();
    let (land, landing) = oneshot::channel();
    let (fail, failing) = oneshot::channel();
    world.ledger.next_on(1, Does::WaitsInTheWrite(landing));
    (world.ledger).next_on(1, Does::WaitsAndGivesUp(failing, "bad-event"));
    let hub = standing(&world, 5);
    world.disk.commit(1, 2);
    let mut called = hub.call(&key(1), 7, Deadline::NONE);
    assert!(poll_once(&mut called).is_pending());
    let called = world.pool.spawn_watched(called);
    world.run();
    world.disk.commit(1, 1);
    world.run();
    land.send(()).expect("5 is being saved");
    world.run();
    assert_eq!(world.ledger.books_of(1), [[5], [6]]);
    fail.send(()).expect("6 is tried");
    world.run();
    assert_eq!(world.ledger.books_of(1), [[5], [6]], "one round of tries");
    assert!(world.disk.letter(1).is_some());
    let called = called.take().expect("answered").expect("by the step");
    assert_eq!(called.turned, Turned::Stopped(failure("bad-event")));
    assert_eq!(holds(&hub), (0, 0));
}

// ------------------------------------------------- every order of things

/// A number below `below`, the next of a sequence that `seed` begins: the same
/// at every run.
fn drawn(seed: &mut u64, below: u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed % below
}

/// Whether the handler was given a book of a stream again only where something
/// had it given: what it came to the time before, and what the hub was told of
/// since. `seen` is what happened to the stream, and this what allows a try after
/// one: the position, moved on by the handler or by a person; a held stream's
/// delay; a step cut short; and after a letter, a wake that says more than what
/// was let go with it.
fn each_try_has_a_cause(seen: &[Seen]) -> Result<(), String> {
    let tries = |at: &usize| matches!(seen[*at], Seen::Tries(_));
    let tries: Vec<usize> = (0..seen.len()).filter(tries).collect();
    for pair in tries.windows(2) {
        let (before, again) = (pair[0], pair[1]);
        if !may_be_tried_again(seen, before, again) {
            return Err(format!("{:?}", &seen[..=again]));
        }
    }
    Ok(())
}

/// Whether a book came to an end so.
fn is_end(seen: &Seen) -> bool {
    use Seen::{Away, GaveUp, Handled, Refused};
    matches!(seen, Handled(_) | Refused | Away | GaveUp)
}

/// Where the tries began of which the one at `at` is the last, each following the
/// one before at once. A call can wait for its turn through all of them.
fn first_of_a_run(seen: &[Seen], at: usize) -> usize {
    let before = seen[..at].iter().rposition(is_end);
    let Some(ended) = before.filter(|ended| !seen[*ended..at].contains(&Seen::Heard)) else {
        return at;
    };
    let tries = |one: &Seen| matches!(one, Seen::Tries(_));
    let tried = seen[..ended].iter().rposition(tries);
    first_of_a_run(seen, tried.expect("an end has a try"))
}

fn may_be_tried_again(seen: &[Seen], before: usize, again: usize) -> bool {
    let (Seen::Tries(first), Seen::Tries(then)) = (seen[before], seen[again]) else {
        panic!("two tries");
    };
    let between = &seen[before..again];
    let told = |of: &[Seen]| of.iter().any(|one| matches!(one, Seen::Told { .. }));
    let came_to = between.iter().find(|one| is_end(one));
    let moved = between.contains(&Seen::Moved);
    let heard_before = |at: usize| {
        let heard = seen[..at].iter().rposition(|one| *one == Seen::Heard);
        heard.map_or(0, |heard| heard + 1)
    };
    match came_to {
        Some(Seen::Handled(next)) => moved || then >= *next,
        // Gone from the store, unless a person moved the position. A message that
        // the hub hears after the refusal may bring the event once more.
        Some(Seen::Refused) => moved || then > first || told(&seen[heard_before(before)..again]),
        Some(Seen::GaveUp) => {
            let writes = between
                .iter()
                .position(|one| matches!(one, Seen::Writes(_)));
            let writes = before + writes.expect("a letter was written");
            // What the hub had heard when the write began is let go. Somebody who
            // told of more than it knew of has a turn of his own.
            let any = |one: &Seen| *one == Seen::Told { any: true };
            told(&seen[heard_before(writes)..again])
                || seen[heard_before(first_of_a_run(seen, before))..again]
                    .iter()
                    .any(any)
        }
        _ => true,
    }
}

/// Whether what a stream still has past the handler's position waits there for a
/// reason: a letter was written when all of it was there. An event recorded later
/// is the stream's next, whose turn was lost.
fn waits_behind_a_letter(seen: &[Seen], head: u64) -> bool {
    let mut seen = seen.iter().rev();
    let last = seen.find_map(|one| match one {
        Seen::Writes(head) => Some(*head),
        _ => None,
    });
    last.is_some_and(|written| written >= head)
}

/// A world in which anything happens, in an order drawn from a seed.
struct Anything {
    world: World,
    hub: Hub<super::fixture::Ledger>,
    broker: Arc<Broker>,
    draws: u64,
    /// What the handler is made to wait for.
    gates: Vec<oneshot::Sender<()>>,
    /// What the store tells, on its way to the hub.
    store: Follower,
    told: CommitSignal,
    /// The commits and deletes that are still on their way.
    late: Vec<Touched>,
    /// How far each stream goes, as far as the hub was told.
    known: BTreeMap<u8, u64>,
    /// Whether an event may be given up, a position moved and the handler
    /// suspended: each leaves a stream behind until its next event.
    behind: bool,
    /// The streams left so by a person.
    left: BTreeSet<u8>,
    /// How far each stream would go, had the saves landed that failed.
    failed: BTreeMap<u8, u64>,
}

impl Anything {
    fn new(world: World, seed: u64) -> Anything {
        let (told, broker) = (CommitSignal::new(), Broker::new(&world.disk));
        let hub = world.start_with(2, told.follow(), &world.disk);
        world.attach(&hub, &broker);
        Anything {
            store: world.disk.plain().follow(),
            draws: seed * 0x9E37_79B9,
            behind: seed.is_multiple_of(2),
            gates: Vec::new(),
            late: Vec::new(),
            known: BTreeMap::new(),
            left: BTreeSet::new(),
            failed: BTreeMap::new(),
            world,
            hub,
            broker,
            told,
        }
    }

    fn drawn(&mut self, below: u64) -> u64 {
        drawn(&mut self.draws, below)
    }

    /// What was committed since the last time is told of; if `late`, not yet.
    fn tells(&mut self, late: bool) {
        let now = &mut Context::from_waker(Waker::noop());
        let Poll::Ready(touched) = std::pin::pin!(self.store.next()).poll(now) else {
            return;
        };
        match late {
            true => self.late.extend(touched),
            false => self.rings(&touched),
        }
    }

    /// The hub is told that these streams were written.
    fn rings(&mut self, touched: &[Touched]) {
        for one in touched {
            let root = if one.stream == *key(1).cover() { 1 } else { 2 };
            let known = self.known.entry(root).or_default();
            *known = one.head.max(*known);
            self.sees(root, Seen::Told { any: false });
        }
        self.told.wrote(touched);
    }

    fn sees(&self, root: u8, seen: Seen) {
        self.world.ledger.sees(key(root).cover(), seen);
    }

    /// `span` passes, and everything there is to do is done.
    fn pass(&mut self, span: Duration) {
        self.world.pass(span);
        for root in [1, 2] {
            self.sees(root, Seen::Heard);
        }
    }

    /// The broker sends every message again that has no answer.
    fn sends_again(&mut self) {
        for root in [1, 2] {
            self.sees(root, Seen::Told { any: true });
        }
        self.broker.send_again();
    }

    /// What the handler does with its next book of the ledger of `root`.
    fn does(&mut self, root: u8) {
        let (open, gate) = oneshot::channel();
        let kinds = if self.behind { 6 } else { 3 };
        let does = match self.drawn(kinds) {
            0 => Does::Away("target-away"),
            1 => Does::Waits(gate),
            2 => Does::WaitsInTheWrite(gate),
            3 => Does::GivesUp("bad-event"),
            4 => Does::WaitsAndGivesUp(gate, "bad-event"),
            _ => Does::GivesUpInTheWrite(gate, "bad-event"),
        };
        self.gates.push(open);
        self.world.ledger.next_on(root, does);
    }

    fn deletes(&mut self, root: u8, late: bool) {
        let head = self.world.disk.head(root);
        if head > 0 && !self.world.disk.is_tombstone(root, head - 1) {
            self.world.disk.delete(root);
            self.tells(late);
        }
    }

    /// A save fails after its caller left, and is told of, now or late, for nobody
    /// knows that it did.
    fn fails(&mut self, root: u8) {
        let from = self.world.disk.head(root);
        let head = from + 1 + self.drawn(3);
        let failed = self.failed.entry(root).or_default();
        *failed = head.max(*failed);
        let stream = key(root).cover().clone();
        let touched = Touched {
            from,
            ..Touched::at(stream, head)
        };
        match self.drawn(3) {
            0 => self.late.push(touched),
            _ => self.rings(&[touched]),
        }
    }

    /// Somebody calls for events there are, and goes on waiting or leaves.
    fn calls(&mut self, root: u8) {
        let head = self.world.disk.head(root) + 1;
        let head = self.drawn(head);
        let any = head > self.known.get(&root).copied().unwrap_or_default();
        self.sees(root, Seen::Told { any });
        let mut called = self.hub.call(&key(root), head, Deadline::NONE);
        let _ = poll_once(&mut called);
        match self.drawn(2) {
            0 => drop(self.world.pool.spawn_watched(called)),
            _ => self.pass(Duration::ZERO),
        }
    }

    /// A person moves the handler's position, or suspends it, or lets it go on.
    fn meddles(&mut self, root: u8) {
        self.left.insert(root);
        if self.drawn(2) == 0 {
            let head = self.world.disk.head(root) + 1;
            let to = self.drawn(head);
            self.world.disk.put(root, to);
            self.sees(root, Seen::Moved);
            return;
        }
        let paused = self.drawn(2) == 0;
        self.world.ledger.pause(root, paused);
    }

    /// One thing that can happen to the ledger of `root`, or in the hub.
    fn happens(&mut self, root: u8) {
        match self.drawn(19) {
            0..4 => {
                let count = 1 + self.drawn(3);
                self.world.disk.commit(root, count);
                let late = self.drawn(3) == 0;
                self.tells(late);
            }
            4 => {
                self.world.disk.commit_large(root, LARGE);
                self.tells(false);
            }
            5..8 => self.does(root),
            8 if self.drawn(2) == 0 => {
                let late = std::mem::take(&mut self.late);
                self.rings(&late);
            }
            8 => self.gates.clear(),
            9 => self.deletes(root, false),
            10 => self.deletes(root, true),
            11 => self.calls(root),
            12 => {
                let head = self.world.disk.head(root);
                if head > 0 {
                    let sequence = self.drawn(head);
                    self.sees(root, Seen::Told { any: true });
                    self.broker.publish_whole(root, sequence);
                }
            }
            13 => self.sends_again(),
            14 => self.pass(3 * SECOND),
            15 if self.behind => self.meddles(root),
            16 => self.fails(root),
            _ => self.pass(Duration::ZERO),
        }
    }

    /// Nothing is in the way any more, and what was late comes.
    fn settles(&mut self) {
        self.gates.clear();
        for root in [1, 2] {
            self.world.ledger.pause(root, false);
            self.world.ledger.forget(root);
        }
        let late = std::mem::take(&mut self.late);
        self.rings(&late);
        // A save that failed is waited for until the stream's next one.
        for (root, head) in std::mem::take(&mut self.failed) {
            if self.world.disk.head(root) < head {
                self.world.disk.commit(root, 1);
                self.tells(false);
            }
        }
        for _ in 0..8 {
            self.pass(60 * SECOND);
            self.sends_again();
        }
        self.pass(Duration::ZERO);
    }

    /// No stream is behind but for a reason, no event was given again but for
    /// one, and the hub keeps nothing.
    fn holds_together(&self) {
        assert_eq!(holds(&self.hub), (0, 0));
        assert_eq!(self.broker.unanswered(), []);
        assert_eq!(self.hub.lost(), 0);
        for root in [1, 2] {
            let seen = self.world.ledger.seen_of(root);
            assert_eq!(each_try_has_a_cause(&seen), Ok(()), "root {root}");
            let (head, position) = (self.world.disk.head(root), self.world.disk.position(root));
            let behind = self.left.contains(&root) || waits_behind_a_letter(&seen, head);
            assert!(
                position == head || behind,
                "{root}: {position} of {head}, {seen:?}"
            );
        }
    }
}

/// Why: the events of a stream are given in order, each once and none lost,
/// however commits, turns, calls, messages, drops past the limit, failures,
/// letters, suspensions, moved positions, deletes and saves that failed with nobody
/// to say so, told of late too, fall together. The tests above force the orders somebody thought of; this forces
/// thousands that nobody did. That a book runs on from the position is held by
/// the handler itself, at every book, and by the broker that no message is
/// answered with nothing saved. When nothing is left to do, and before anything
/// else comes that would hide it: nothing is kept in memory, no stream is behind
/// but for a letter or a person, and no event was given again with nothing to
/// have it given. Then a next event brings whatever was let go.
///
/// It runs on one thread, so nothing comes in the middle of a step's end: that is
/// `who_asked_during_the_tries_is_answered_by_them_however_late_he_is_heard` and
/// `an_event_told_of_as_the_failed_turn_ends_is_let_go_too`. Nor does it see a
/// pause that is missing: it checks what was tried and why, never when.
#[test]
fn whatever_happens_every_event_is_given_in_order_and_none_is_lost() {
    for seed in 1..=2_000 {
        for world in kinds() {
            let mut anything = Anything::new(world, seed);
            let round = AssertUnwindSafe(|| {
                for _ in 0..50 {
                    let root = 1 + u8::from(anything.drawn(2) == 0);
                    anything.happens(root);
                }
                anything.settles();
                anything.holds_together();
                for root in [1, 2] {
                    anything.world.disk.commit(root, 1);
                    anything.tells(false);
                }
                anything.pass(60 * SECOND);
                anything.left.clear();
                anything.holds_together();
                for root in [1, 2] {
                    assert_eq!(anything.world.disk.letter(root), None, "root {root}");
                }
            });
            if let Err(failed) = catch_unwind(round) {
                eprintln!("in the order of seed {seed}");
                resume_unwind(failed);
            }
        }
    }
}

// ------------------------------------------------- a save that never landed

/// A handler level with the three events of ledger 1, and what tells its hub.
fn level(world: &World) -> (Hub<super::fixture::Ledger>, CommitSignal) {
    let told = CommitSignal::new();
    let hub = world.start_with(1, told.follow(), &world.disk);
    world.disk.commit(1, 3);
    world.disk.put(1, 3);
    (hub, told)
}

/// A save of ledger 1's events from `from` to `head` whose caller left: nobody knows
/// whether it landed.
fn unanswered(from: u64, head: u64) -> Touched {
    Touched {
        from,
        ..Touched::at(key(1).cover().clone(), head)
    }
}

/// The save of ledger 1's event at `sequence` lands, and is told of.
fn saved(sequence: u64) -> Touched {
    Touched::wrote(key(1).cover().clone(), &[event(sequence)])
}

/// Why (ruling 592): a save of three events fails after its caller left, and the
/// stream's next one writes a single event. The handler handles it; were it still owed
/// the three, it would be tried again until the stream had grown that far, with an
/// error logged each time. However the two are told of: apart, or as one.
#[test]
fn a_save_that_never_landed_is_waited_for_until_the_next_one_only() {
    for apart in [true, false] {
        for mut world in [World::one_a_call(), World::new()] {
            let (_hub, told) = level(&world);
            told.wrote(&[unanswered(3, 6)]);
            if apart {
                world.run();
                assert_eq!(world.ledger.held().len(), 1, "it may be there yet");
            }
            world.disk.commit(1, 1);
            told.wrote(&[saved(3)]);
            world.pass(Duration::from_secs(1_000));
            assert_eq!(world.ledger.books_of(1), [[3]]);
            let tries = world.ledger.held().len();
            assert_eq!(tries, usize::from(apart), "no try after that");
            world.pass(Duration::from_secs(1_000));
            assert_eq!(world.ledger.held().len(), tries);

            world.disk.commit(1, 1);
            told.wrote(&[saved(4)]);
            world.run();
            assert_eq!(world.disk.position(1), 5, "and it goes on");
        }
    }
}

/// Why (ruling 592): what is told of while the handler works is not lost with the
/// claim that is given up. Told out of their order, the later saves are handled all
/// the same.
#[test]
fn no_saved_event_is_missed_beside_one_that_never_landed() {
    for told_of in [[3, 4], [4, 3]] {
        for mut world in [World::one_a_call(), World::new()] {
            let (_hub, told) = level(&world);
            world.disk.commit(1, 2);
            let open = world.ledger.waits_on(1);
            told.wrote(&[saved(told_of[0])]);
            world.run();
            told.wrote(&[unanswered(3, 6)]);
            world.run();
            told.wrote(&[saved(told_of[1])]);
            world.run();
            drop(open);
            world.pass(Duration::from_secs(1_000));
            assert_eq!(world.ledger.books_of(1).concat(), [3, 4]);
            assert_eq!(world.ledger.held(), []);
        }
    }
}

/// Why (ruling 592): the failed save may be told of late, and more than once, while the
/// handler works on the very event that has its place. What the turn in hand finds says
/// nothing of a save it was not told of, and the next turn has to know it still.
#[test]
fn a_save_that_never_landed_may_be_told_of_after_the_one_in_its_place() {
    let mut world = World::one_a_call();
    let (_hub, told) = level(&world);
    world.disk.commit(1, 1);
    let open = world.ledger.waits_on(1);
    told.wrote(&[saved(3)]);
    world.run();
    told.wrote(&[unanswered(3, 6)]);
    world.run();
    drop(open);
    world.run();
    told.wrote(&[unanswered(3, 6)]);
    world.pass(Duration::from_secs(1_000));
    assert_eq!(world.ledger.books_of(1), [[3]]);
    assert_eq!(world.ledger.held(), []);
}

/// Why (ruling 592): a second save fails while the store is read that shows the first
/// to have failed, and is told of before the read ends. The stream is owed that save
/// from then on; were it forgotten with the first, nothing could ever show that it
/// failed, and the stream would be tried on after every save that follows.
#[test]
fn a_save_that_fails_while_the_store_is_read_is_not_waited_for_either() {
    let mut world = World::one_a_call();
    let (_hub, told) = level(&world);
    told.wrote(&[unanswered(3, 6)]);
    world.run();
    world.disk.commit(1, 1);
    told.wrote(&[saved(3)]);
    let answers = world.disk.slow_read();
    world.pass(Duration::from_secs(1_000));
    assert_eq!(world.disk.position(1), 4, "and the end is being read");
    told.wrote(&[unanswered(4, 6)]);
    world.run();
    drop(answers);
    world.pass(Duration::from_secs(1_000));
    world.disk.commit(1, 1);
    told.wrote(&[saved(4)]);
    world.pass(Duration::from_secs(1_000));
    assert_eq!(world.ledger.books_of(1), [[3], [4]]);
    assert_eq!(
        world.ledger.held().len(),
        1,
        "before the first save after it"
    );
}

/// Why: who waits for an event of the save is not told that it is handled, for the
/// store holds none; nor is he, or anybody, kept waiting for good.
#[test]
fn who_asks_for_an_event_that_never_landed_is_told_to_try_later() {
    let mut world = World::one_a_call();
    let (hub, told) = level(&world);
    world.disk.commit(1, 1);
    told.wrote(&[saved(3)]);
    told.wrote(&[unanswered(3, 6)]);
    let asked = world
        .pool
        .spawn_watched(hub.call(&key(1), 6, Deadline::NONE));
    world.run();
    let answered = asked.take().expect("it is answered");
    assert!(matches!(answered.expect("told").turned, Turned::Away(_)));
    assert_eq!(world.disk.position(1), 4);
}

/// Why (C-1192): a save that did land, its caller gone, is handled whole, by a
/// handler that takes one event at a time too: it stands within that save after each,
/// and nothing there says that the save failed.
#[test]
fn a_save_that_landed_with_its_caller_gone_is_handled_whole() {
    for mut world in [World::one_a_call(), World::new()] {
        let (_hub, told) = level(&world);
        world.disk.commit(1, 3);
        told.wrote(&[unanswered(3, 6)]);
        world.run();
        assert_eq!(world.ledger.books_of(1).concat(), [3, 4, 5]);
        assert_eq!(world.disk.position(1), 6);
        assert_eq!(world.ledger.held(), []);
    }
}
