//! What a hub does at its start with the events that were saved for its handler. Who is
//! handed what, and in which order, is held over a whole kernel in angzarr-embedded
//! (its outbox.test.rs); here is what the hub promises its host.

use std::time::Duration;

use futures_channel::oneshot;

use super::fixture::World;
use crate::component::local_pool::locked;

/// Why: a stop closes the store after it. A start that still waited for the store, or for
/// its next attempt, would hold it open, and read from it once it is closed.
#[test]
fn a_stop_ends_a_start_that_waits_for_the_store() {
    let mut world = World::new();
    let (_open, hangs) = oneshot::channel::<()>();
    world.disk.faulty.hold_outbox_read(async move {
        let _ = hangs.await;
    });
    let hub = world.start(1);
    world.run();
    let stopped = world.pool.spawn_watched(hub.stop());
    world.run();
    assert_eq!(stopped.take(), Some(0));
    assert_eq!(world.pool.live(), 0);

    world.disk.faulty.fail_outbox_reads(1);
    let hub = world.start(1);
    world.run();
    assert_eq!(world.pool.live(), 3, "it waits for its next attempt");
    let stopped = world.pool.spawn_watched(hub.stop());
    world.run();
    assert_eq!(stopped.take(), Some(0));
    assert_eq!(world.pool.live(), 0);
}

/// Why: the start reads the store in a task of its own, which a busy executor may come to
/// late. A host that closed the store on a stop that had not waited for it would close it
/// under a read.
#[test]
fn a_stop_ends_only_once_the_starts_task_has() {
    let mut world = World::new();
    let (_open, hangs) = oneshot::channel::<()>();
    world.disk.faulty.hold_outbox_read(async move {
        let _ = hangs.await;
    });
    let hub = world.start(1);
    world.run();
    // The dispatcher's and the instance's were spawned before it.
    let start = world.pool.take_out(2);
    assert!(start.is_some());
    let stopped = world.pool.spawn_watched(hub.stop());
    world.run();
    assert_eq!(stopped.take(), None, "it has the store yet");
    world.pool.put_back(2, start);
    world.run();
    assert_eq!(stopped.take(), Some(0));
}

/// Why (BUS-AWAY-001): a store that is away for an hour must not be asked in a busy loop,
/// nor given up.
#[test]
fn what_waits_is_asked_for_again_on_the_hosts_curve() {
    let mut world = World::new();
    world.disk.commit_waiting(1, 1);
    world.disk.faulty.fail_outbox_reads(3);
    let _hub = world.start(1);
    world.run();
    // Each a tenth less than the curve says, by the clock's chance.
    let pauses = [900, 1800, 3600].map(Duration::from_millis);
    for pause in pauses {
        assert!(world.ledger.books().is_empty(), "before {pause:?}");
        world.pass(pause);
    }
    assert_eq!(world.time.asked(), pauses);
    assert_eq!(world.ledger.books_of(1), [[0]]);
}

/// Why (C-2514): a copy that is gone for good told nobody of what it saved, and nothing more
/// may come on that stream. One look alone may see what another copy is only now at work on.
/// And its task ends with the hub, or it reads a store that is closed.
#[test]
fn what_nobody_told_of_is_handed_on_at_the_second_look() {
    let mut world = World::looked_after();
    let hub = world.start_fed(1);
    world.run();
    world.disk.commit_waiting(1, 1);
    world.pass(Duration::from_secs(10));
    assert!(world.ledger.books().is_empty(), "seen once");
    world.pass(Duration::from_secs(10));
    assert_eq!(world.ledger.books_of(1), [[0]]);
    let stopped = world.pool.spawn_watched(hub.stop());
    world.run();
    assert_eq!(stopped.take(), Some(0));
    assert_eq!(world.pool.live(), 0);
}

/// Why: one damaged row must not leave to nobody what a copy that is gone had saved for every
/// other stream, and whoever runs the handler must hear of the row: once, not every ten seconds.
#[test]
fn a_stream_that_cannot_be_read_is_told_of_and_the_others_are_handed_on() {
    for damaged in [1, 2] {
        let mut world = World::looked_after();
        *locked(&world.ledger.hidden) = Some(damaged);
        let _hub = world.start_fed(1);
        world.run();
        for root in [1, 2] {
            world.disk.commit_waiting(root, 1);
        }
        for _ in 0..4 {
            world.pass(Duration::from_secs(10));
        }
        assert_eq!(world.ledger.books_of(3 - damaged), [[0]]);
        assert_eq!(world.ledger.books_of(damaged), [[0_u64; 0]; 0]);
        let unread = "angzarr-ports-store-dead-letter-unreadable".to_string();
        assert_eq!(world.ledger.held(), [(None, unread, u32::MAX)]);
        *locked(&world.ledger.hidden) = None;
        for _ in 0..2 {
            world.pass(Duration::from_secs(10));
        }
        assert_eq!(world.ledger.books_of(damaged), [[0]], "once it is mended");
    }
}

/// Why: a hub whose broker brings it everything would have each copy read the store every ten
/// seconds for nothing.
#[test]
fn a_handler_that_is_told_of_everything_is_not_looked_after() {
    let mut world = World::new();
    let _hub = world.start_fed(1);
    world.run();
    world.disk.commit_waiting(1, 1);
    for _ in 0..10 {
        world.pass(Duration::from_secs(10));
    }
    assert!(world.ledger.books().is_empty());
    assert_eq!(world.time.asked(), []);
}
