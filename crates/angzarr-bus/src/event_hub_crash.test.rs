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

/// Why: a message is answered done only after its position or a letter is
/// saved, with a crash at every point between. One stream is away twice and
/// gets events during its hold and under its running step; one is long; one is
/// given up twice. Whenever the process dies, the broker's unanswered messages
/// and the store's letters together say every stream that is owed; and each of
/// those is handled to its end with its next event.
#[test]
fn a_message_is_answered_done_only_after_its_position_or_a_letter_is_saved() {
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
        for root in ROOTS {
            let owed = world.disk.position(root) < world.disk.head(root);
            let said = world.disk.letter(root).is_some();
            assert_eq!(owed, said, "{root}, dead before {point}");
            let next = world.disk.head(root);
            world.disk.commit(root, 1);
            broker.publish(root, next);
        }
        world.run();
        world.pass(LONG);
        assert_all_handled(world, point);
        assert_eq!(broker.unanswered(), [], "dead before {point}");
        assert_in_order(world, |root| positions[usize::from(root) - 1]);
    });
}

/// Why (C-1477): the same in process, where a commit's teller keeps nothing.
/// Whenever the process dies, the start hands nothing, and each stream's next
/// event has all that was owed handed, in order: an event waits, and none is
/// passed over.
#[test]
fn in_process_a_crash_leaves_what_is_owed_to_the_streams_next_event() {
    let story = |world: &mut World| {
        let hub = world.start(1);
        world.ledger.next_on(1, Does::Away("target-away"));
        world.ledger.next_on(2, Does::StopsAt(3));
        world.ledger.next_on(4, Does::GivesUp("bad-event"));
        for (root, count) in [(1, 150), (2, 5), (3, 2), (4, 1)] {
            world.disk.commit(root, count);
        }
        world.run();
        for root in ROOTS {
            world.disk.commit(root, 1);
            world.run();
        }
        world.pass(Duration::from_secs(1));
        for root in ROOTS {
            world.disk.commit(root, 70);
        }
        world.run();
        let _stopping = world.pool.spawn_watched(hub.stop());
        world.run();
        for root in ROOTS {
            world.disk.commit(root, 1);
        }
    };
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
