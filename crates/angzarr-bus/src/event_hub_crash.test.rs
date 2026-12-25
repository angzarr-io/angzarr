//! The rule that must never break, with the process dying at every point. A
//! story is run once whole, to count its writes and its answers; then once for
//! each of them, dying just before it, and started again. The fixture's broker
//! checks every answer as it is given, before the crash and after.

use std::time::Duration;

use super::fixture::{ledger, now, Broker, Does, World};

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

/// Every stream was read to its end, and none waits.
fn assert_all_handled(world: &World, point: u32) {
    for root in ROOTS {
        let head = world.disk.head(root);
        let position = world.disk.position(root);
        assert_eq!(position.next, head, "{root}, dead before {point}");
        assert_eq!(position.waiting, None, "{root}, dead before {point}");
    }
}

/// Why: 8d.4: a message is answered done only after its position or its mark
/// is saved, with a crash at every point between. One stream fails twice and
/// gets events during its hold and under its running step; one is long; one is
/// suspended, and released; one is parked, and its letter deleted. Whenever the
/// process dies, the broker's unanswered messages and the store's marks
/// together say everything that is owed: started again, with no new event,
/// every stream is handled to its end.
#[test]
fn a_message_is_answered_done_only_after_its_position_or_its_mark_is_saved() {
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
        world.ledger.next_on(1, Does::Fails("target-away"));
        world.ledger.next_on(1, Does::Fails("target-away"));
        let gate = world.ledger.waits_on(1);
        world.ledger.pause(3, true);
        world.ledger.next_on(4, Does::Parks("undecodable"));
        for (root, count) in [(1, 2), (2, 150), (3, 2), (4, 1)] {
            publish(world, root, count);
        }
        world.run();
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
        world.ledger.pause(3, false);
        world.disk.delete_letters(4);
        now(hub.take_up()).expect("read");
        world.run();
        broker
    };
    at_every_point(story, |world, broker, point| {
        let positions: Vec<u64> = ROOTS.map(|root| world.disk.position(root).next).collect();
        let hub = world.start_fed(2);
        now(hub.take_up()).expect("read");
        let _attached = world.attach(&hub, &broker);
        world.run();
        world.pass(LONG);
        assert_all_handled(world, point);
        assert_eq!(broker.unanswered(), [], "dead before {point}");
        assert_in_order(world, |root| positions[usize::from(root) - 1]);
    });
}

/// Why: the same in process, where a commit's teller keeps nothing. What the
/// marks say at the crash is handled by the next start with no new event; what
/// they do not say is the accepted cost (ruling 39), and is handled with its
/// stream's next event. Nothing is in neither.
#[test]
fn in_process_a_crash_loses_nothing_that_was_marked() {
    let story = |world: &mut World| {
        let hub = world.start(1);
        world.ledger.next_on(1, Does::Fails("target-away"));
        world.ledger.next_on(2, Does::StopsAt(3));
        world.ledger.pause(3, true);
        world.ledger.next_on(4, Does::Fails("target-away"));
        for (root, count) in [(1, 150), (2, 5), (3, 2), (4, 1)] {
            world.disk.commit(root, count);
        }
        world.run();
        for root in ROOTS {
            world.disk.commit(root, 1);
        }
        world.pass(Duration::from_secs(1));
        world.ledger.pause(3, false);
        now(hub.take_up()).expect("read");
        world.run();
        let stopping = world.pool.spawn_watched(hub.stop());
        world.run();
        for root in ROOTS {
            world.disk.commit(root, 1);
        }
        if let Some(stopping) = stopping.take() {
            world.pool.spawn_watched(stopping.mark());
            world.run();
        }
    };
    at_every_point(story, |world, (), point| {
        let marked: Vec<u8> = ROOTS
            .filter(|root| world.disk.position(*root).waiting.is_some())
            .collect();
        let hub = world.start(1);
        now(hub.take_up()).expect("read");
        world.run();
        world.pass(LONG);
        for root in marked {
            let position = world.disk.position(root);
            assert_eq!(position.next, world.disk.head(root), "dead before {point}");
            assert_eq!(position.waiting, None, "dead before {point}");
        }
        ROOTS.for_each(|root| world.disk.commit(root, 1));
        world.run();
        assert_all_handled(world, point);
    });
}

/// Why: ruling 75 at its end. With the marks made, a stop leaves nothing to
/// the accepted cost: every stream with work owed, waiting its turn or
/// committed while the handler stopped, is handled by the next start alone.
#[test]
fn after_a_whole_stop_the_next_start_handles_everything() {
    let mut world = World::new();
    let hub = world.start(1);
    world.ledger.next_on(1, Does::Fails("target-away"));
    let gate = world.ledger.waits_on(2);
    world.disk.commit(1, 2);
    world.disk.commit(2, 2);
    world.run();
    world.disk.commit(3, 200);
    world.run();
    let stopping = world.pool.spawn_watched(hub.stop());
    world.run();
    world.disk.commit(2, 1);
    world.disk.commit(4, 1);
    drop(gate);
    world.run();
    let stopping = stopping.take().expect("stopped");
    let left = world.finish(stopping.mark());
    assert_eq!(left.len(), 4);
    assert!(left.iter().any(|one| one.stream.cover() == &ledger(4)));

    world.crash();
    let hub = world.start(1);
    now(hub.take_up()).expect("read");
    world.run();
    assert_all_handled(&world, 0);
}
