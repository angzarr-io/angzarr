//! The rule that must never break, with the process dying at every point. A
//! story is run once whole, to count its writes and its answers; then once for
//! each of them, dying just before it, and started again. The fixture's broker
//! checks every answer as it is given, before the crash and after.

use std::time::Duration;

use super::fixture::{Broker, Does, World};

/// The streams the stories are about.
const ROOTS: std::ops::RangeInclusive<u8> = 1..=4;

const LONG: Duration = Duration::from_secs(600);

/// Run `story` whole, then once for each write or answer it makes, the
/// process dying just before that one; `after` starts it again and judges.
fn at_every_point<T>(story: impl Fn(&mut World) -> T, after: impl Fn(&mut World, T, u32)) {
    let mut whole = World::new();
    let _ = story(&mut whole);
    let points = whole.fuse.burnt();
    assert!(points > 10, "the story writes and answers: {points}");
    for point in 0..=points {
        let mut world = World::new();
        world.fuse.cut(point);
        let left = story(&mut world);
        world.crash();
        after(&mut world, left, point);
    }
}

/// Each stream's events were given to business code in order, none before
/// those below it, whatever was given again.
fn assert_in_order(world: &World, from: impl Fn(u8) -> u64) {
    for root in ROOTS {
        let mut next = from(root);
        for sequence in world.ledger.books_of(root).concat() {
            assert!(sequence <= next, "{root}: {sequence} before {next}");
            next = next.max(sequence + 1);
        }
    }
}

/// Every stream was read to its end, and no letter is left.
fn assert_all_handled(world: &World, point: u32) {
    for root in ROOTS {
        let head = world.disk.head(root);
        assert_eq!(
            world.disk.position(root),
            head,
            "{root}, dead before {point}"
        );
        assert_eq!(world.disk.letter(root), None, "{root}, dead before {point}");
    }
}

/// Why (BUS-FEED-003, C-2369): the answer is no part of the handler's write, so a
/// process can die between them. Wherever it dies, the broker still has each
/// message whose event is not handled, and the next start is brought them: it
/// handles every stream to its end, with no further event of any and nothing told
/// of by anybody else.
#[test]
fn a_message_is_answered_done_only_after_its_event_is_handled() {
    let story = |world: &mut World| {
        let broker = Broker::new(&world.disk);
        let hub = world.start_fed(2);
        let _attached = world.attach(&hub, &broker);
        let publish = |world: &World, root: u8, count: u64| {
            let from = world.disk.head(root);
            world.disk.commit(root, count);
            for sequence in from..from + count {
                broker.publish(root, sequence);
            }
        };
        world.ledger.next_on(1, Does::Away("target-away"));
        world.ledger.next_on(1, Does::Away("target-away"));
        let gate = world.ledger.waits_on(1);
        for _ in 0..2 {
            world.ledger.next_on(4, Does::GivesUp("bad-event"));
        }
        for (root, count) in [(1, 2), (2, 150), (3, 2), (4, 1)] {
            publish(world, root, count);
        }
        world.run();
        broker.send_again();
        for root in [1, 3, 4] {
            publish(world, root, 1);
        }
        world.run();
        world.pass(Duration::from_secs(1));
        world.pass(Duration::from_secs(2));
        publish(world, 1, 1);
        world.run();
        drop(gate);
        world.run();
        broker
    };
    at_every_point(story, |world, broker, point| {
        let positions: Vec<u64> = ROOTS.map(|root| world.disk.position(root)).collect();
        let hub = world.start_fed(2);
        let _attached = world.attach(&hub, &broker);
        world.run();
        world.pass(LONG);
        assert_all_handled(world, point);
        assert_eq!(broker.unanswered(), [], "dead before {point}");
        assert_in_order(world, |root| positions[usize::from(root) - 1]);
    });
}

/// The same in process, where nobody but the store keeps an event: a story of a hub that
/// is told by the commits, each made by `commit`.
fn told_by_commits(commit: impl Fn(&World, u8, u64)) -> impl Fn(&mut World) {
    move |world| {
        let hub = world.start(1);
        world.ledger.next_on(1, Does::Away("target-away"));
        world.ledger.next_on(2, Does::StopsAt(3));
        world.ledger.next_on(4, Does::GivesUp("bad-event"));
        for (root, count) in [(1, 150), (2, 5), (3, 2), (4, 1)] {
            commit(world, root, count);
        }
        world.run();
        for root in ROOTS {
            commit(world, root, 1);
            world.run();
        }
        world.pass(Duration::from_secs(1));
        for root in ROOTS {
            commit(world, root, 70);
        }
        world.run();
        let _stopping = world.pool.spawn_watched(hub.stop());
        world.run();
        for root in ROOTS {
            commit(world, root, 1);
        }
    }
}

/// Why (BUS-RUN-005): the events were saved for the handler. Whenever the process dies,
/// the start hands all that was owed, in order, with no further event: a client was
/// answered, and may never send another command.
#[test]
fn in_process_a_start_hands_what_a_crash_left() {
    let story = told_by_commits(|world, root, count| world.disk.commit_waiting(root, count));
    at_every_point(story, |world, (), point| {
        let positions: Vec<u64> = ROOTS.map(|root| world.disk.position(root)).collect();
        let _hub = world.start(1);
        world.run();
        assert_all_handled(world, point);
        assert_in_order(world, |root| positions[usize::from(root) - 1]);

        world.crash();
        let _hub = world.start(1);
        world.run();
        assert!(world.ledger.books().is_empty(), "and nothing twice");
    });
}

/// Why: events that were saved for nobody, before the handler was there. Whenever the
/// process dies, the start hands nothing, and each stream's next event has all that was
/// owed handed, in order: an event waits, and none is passed over.
#[test]
fn in_process_what_was_saved_for_nobody_waits_for_the_streams_next_event() {
    let story = told_by_commits(|world, root, count| world.disk.commit(root, count));
    at_every_point(story, |world, (), point| {
        let positions: Vec<u64> = ROOTS.map(|root| world.disk.position(root)).collect();
        let _hub = world.start(1);
        world.run();
        world.pass(LONG);
        assert!(world.ledger.books().is_empty(), "dead before {point}");
        ROOTS.for_each(|root| world.disk.commit(root, 1));
        world.run();
        assert_all_handled(world, point);
        assert_in_order(world, |root| positions[usize::from(root) - 1]);
    });
}
