//! Several copies of a handler on one consumer.

use std::time::Duration;

use angzarr_bus_nats::Settings;

use crate::world::{Seen, World};

/// Why (rulings 457, 634): one stream whose event always fails has 1,500 more waiting, more
/// than both copies may hold, and the server brings each to either copy. The failing event is
/// tried once in each pause of each copy, not once for each message that waits, nor for one
/// that only the other copy had; no other stream waits for it; and once it is mended, all
/// follow, with nothing new published.
#[tokio::test(flavor = "multi_thread")]
async fn one_poisonous_stream_with_many_waiting_is_tried_once_a_pause_by_each_copy() {
    const POISON: u8 = 100;
    const BEHIND: u64 = 1_500;
    const OTHERS: u8 = 30;
    const PAUSE: Duration = Duration::from_secs(2);
    let world = World::new(Settings::default()).await;
    (0..10_000).for_each(|_| world.is_away_for(POISON));
    let copies = [world.attached(PAUSE).await, world.attached(PAUSE).await];
    world.write(POISON, 1 + BEHIND).await;
    for root in 1..=OTHERS {
        world.write(root, 3).await;
    }
    let others = |seen: &Seen| (1..=OTHERS).all(|root| seen.done(root).len() == 3);
    let seen = world.until(others).await;
    let tries = |seen: &Seen| {
        seen.books
            .iter()
            .filter(|(root, _)| *root == POISON)
            .count()
    };
    assert!(tries(&seen) > 0, "it was not reached");

    let before = tries(&seen);
    tokio::time::sleep(PAUSE * 3).await;
    let tries = tries(&world.until(|_| true).await) - before;
    // At the first moment, and at each of the three when a pause is over.
    let copies_and_tries = 2 * 4;
    assert!(tries <= copies_and_tries, "{tries} tries in 3 pauses");

    world.handles(POISON);
    world
        .until(|seen| seen.done(POISON).len() as u64 == 1 + BEHIND)
        .await;
    assert_eq!(world.position(POISON).await, 1 + BEHIND);
    assert_eq!(world.letter(POISON).await, None);
    drop(copies);
}
