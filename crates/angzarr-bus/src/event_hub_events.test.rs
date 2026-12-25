//! An event comes with its message (BUS-FEED-004, ruling 442): a handler is
//! given what the commit or the message brought, and the store is asked for the
//! events missing before it alone. Every test here counts the reads of events
//! that the hub made, in a build with `purge` as in one without.

use std::time::Duration;

use futures_channel::oneshot;

use super::fixture::{failure, key, Broker, Does, World};
use super::{Hub, Turned};
use crate::component::fixture::poll_once;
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

/// Why (C-1485): a caller that waited for an event that had come behind one that
/// failed is told of the failure by the turn that met it: a turn of its own would be a
/// second round of tries of the same event.
#[test]
fn a_call_for_an_event_let_go_is_answered_by_the_failure() {
    let mut world = World::one_a_call();
    let (open, gate) = oneshot::channel();
    (world.ledger).next_on(1, Does::WaitsAndGivesUp(gate, "bad-event"));
    let hub = standing(&world, 5);
    world.disk.commit(1, 1);
    world.disk.commit(1, 1);
    world.run();
    let called = hub.call(&key(1), 7, Deadline::NONE);
    let called = world.pool.spawn_watched(called);
    world.run();
    open.send(()).expect("it waits");
    world.run();
    let called = called.take().expect("answered").expect("by the step");
    assert_eq!(called.turned, Turned::Stopped(failure("bad-event")));
    assert_eq!(world.ledger.books_of(1), [[5]]);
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
/// not given, and what it was put back before is read.
#[test]
fn a_position_moved_meanwhile_holds_at_the_next_event() {
    for (moved, given, read) in [
        (7, vec![5, 7], vec![]),
        (3, vec![5, 3, 4, 5, 6, 7], vec![3, 4]),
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
        let released = hub.tell(&key(1), 8);
        assert_eq!(world.finish(released), Turned::To { next: 8 });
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

// ------------------------------------------------- every order of things

/// A number below `below`, the next of a sequence that `seed` begins: the same
/// at every run.
fn drawn(seed: &mut u64, below: u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed % below
}

/// One thing that can happen to the ledger of `root`, or in the hub, drawn from
/// `seed`. What the handler is made to wait for is kept in `gates`.
fn happens(world: &mut World, root: u8, seed: &mut u64, gates: &mut Vec<oneshot::Sender<()>>) {
    let deleted = |world: &World| {
        let head = world.disk.head(root);
        head == 0 || world.disk.is_tombstone(root, head - 1)
    };
    let (open, gate) = oneshot::channel();
    match drawn(seed, 16) {
        0..4 => world.disk.commit(root, 1 + drawn(seed, 3)),
        4 => world.disk.commit_large(root, LARGE),
        5 => world.ledger.next_on(root, Does::Away("target-away")),
        6 => world.ledger.next_on(root, Does::GivesUp("bad-event")),
        7 => {
            gates.push(open);
            let does = match drawn(seed, 4) {
                0 => Does::Waits(gate),
                1 => Does::WaitsInTheWrite(gate),
                2 => Does::WaitsAndGivesUp(gate, "bad-event"),
                _ => Does::GivesUpInTheWrite(gate, "bad-event"),
            };
            world.ledger.next_on(root, does);
        }
        8 => gates.clear(),
        9 => {
            let to = drawn(seed, world.disk.head(root) + 1);
            world.disk.put(root, to);
        }
        10 => world.ledger.pause(root, drawn(seed, 2) == 0),
        11 if !deleted(world) => world.disk.delete(root),
        12 => world.pass(3 * SECOND),
        _ => world.run(),
    }
}

/// Why: the events of a stream are given in order, each once and none lost,
/// however commits, turns, drops past the limit, failures, letters, suspensions,
/// moved positions and deletes fall together. The tests above force the orders
/// somebody thought of; this forces a thousand that nobody did. That a book runs
/// on from the position is held by the handler itself, at every book.
#[test]
fn whatever_happens_every_event_is_given_in_order_and_none_is_lost() {
    for seed in 1..=1_000 {
        for mut world in kinds() {
            let mut draws = seed * 0x9E37_79B9;
            let mut gates = Vec::new();
            let hub = world.start(2);
            for _ in 0..40 {
                let root = 1 + u8::from(drawn(&mut draws, 2) == 0);
                happens(&mut world, root, &mut draws, &mut gates);
            }
            gates.clear();
            for root in [1, 2] {
                world.ledger.pause(root, false);
                world.ledger.forget(root);
                world.disk.commit(root, 1);
            }
            world.pass(60 * SECOND);
            for root in [1, 2] {
                let (head, position) = (world.disk.head(root), world.disk.position(root));
                assert_eq!(position, head, "seed {seed}, root {root}");
                assert_eq!(world.disk.letter(root), None, "seed {seed}, root {root}");
            }
            assert_eq!(hub.lost(), 0);
        }
    }
}
