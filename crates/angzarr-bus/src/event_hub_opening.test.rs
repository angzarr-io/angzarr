//! What a hub does at its start with the events that were saved for its handler. Who is
//! handed what, and in which order, is held over a whole kernel in angzarr-embedded
//! (its outbox.test.rs); here is what the hub promises its host.

use std::time::Duration;

use futures_channel::oneshot;

use super::fixture::World;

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
    assert_eq!(stopped.take(), Some(()));
    assert_eq!(world.pool.live(), 0);

    world.disk.faulty.fail_outbox_reads(1);
    let hub = world.start(1);
    world.run();
    assert_eq!(world.pool.live(), 3, "it waits for its next attempt");
    let stopped = world.pool.spawn_watched(hub.stop());
    world.run();
    assert_eq!(stopped.take(), Some(()));
    assert_eq!(world.pool.live(), 0);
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
    for seconds in [1, 2, 4] {
        assert!(world.ledger.books().is_empty(), "before {seconds}");
        world.pass(Duration::from_secs(seconds));
    }
    assert_eq!(world.time.asked(), [1, 2, 4].map(Duration::from_secs));
    assert_eq!(world.ledger.books_of(1), [[0]]);
}
