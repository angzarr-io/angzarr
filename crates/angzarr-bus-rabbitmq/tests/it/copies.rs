//! Several copies of a handler on one queue: they share the work, and each stream is
//! handled in its order, whatever becomes of another.

use std::time::Duration;

use crate::world::World;

/// Why (ruling 607): the copies are there for speed, and the queue hands one stream's
/// events to whichever has room. So each does part of the work, and what is saved of a
/// stream is every event, once, in order.
#[tokio::test(flavor = "multi_thread")]
async fn two_copies_under_load_handle_every_stream_in_its_order() {
    const STREAMS: u8 = 20;
    const ROUNDS: u64 = 10;
    const EACH: u64 = 5;
    let mut world = World::new().await;
    world.works = Duration::from_millis(1);
    let _copies = [world.copy().await, world.copy().await];
    for _ in 0..ROUNDS {
        for root in 1..=STREAMS {
            world.write(root, EACH).await;
        }
    }
    let all = ROUNDS * EACH;
    let seen = world
        .until("every event", |seen| {
            (1..=STREAMS).all(|root| seen.handled(root) >= all)
        })
        .await;
    for root in 1..=STREAMS {
        let events = seen.events(root);
        assert_eq!(events, (0..all).collect::<Vec<_>>(), "stream {root}");
    }
    assert!(seen.by(0) > 0 && seen.by(1) > 0, "one did it all: {seen:?}");
}

/// Why (rulings 457, 633, 634): one stream whose event always fails has 1,500 more
/// waiting, more than both copies may hold. Neither copy is filled by them, so the others
/// go on at once; the failing event is tried about once in each pause of each copy, not once
/// for each that waits; and once it is mended, all follow in order, with nothing new
/// published.
#[tokio::test(flavor = "multi_thread")]
async fn one_poisonous_stream_with_many_waiting_stops_no_other_and_goes_on_once_mended() {
    const POISON: u8 = 100;
    const BEHIND: u64 = 1_500;
    const OTHERS: u8 = 30;
    let mut world = World::pausing(Duration::from_secs(2)).await;
    world.fails(POISON);
    let copies = [world.copy().await, world.copy().await];
    world.write(POISON, 1 + BEHIND).await;
    let given_up = |seen: &crate::world::Seen| seen.failed.get(&POISON).copied().unwrap_or(0);
    world
        .until("it is given up", |seen| given_up(seen) > 0)
        .await;
    assert!(world.has_a_letter().await);

    let began = std::time::Instant::now();
    for root in 1..=OTHERS {
        world.write(root, 3).await;
    }
    let all = |seen: &crate::world::Seen| (1..=OTHERS).all(|root| seen.handled(root) == 3);
    let seen = world.until("every other stream", all).await;
    let took = began.elapsed();
    assert!(took < Duration::from_secs(10), "they waited: {took:?}");
    assert_eq!(seen.handled(POISON), 0);

    let before = given_up(&seen);
    tokio::time::sleep(world.pause * 3).await;
    let seen = world.until("a look", |_| true).await;
    let tries = given_up(&seen) - before;
    // At the first moment, and at each of the three when a pause is over.
    let copies_and_tries = 2 * 4;
    assert!(tries <= copies_and_tries, "{tries} tries in 3 pauses");

    world.mended(POISON);
    let what = "all that waited";
    let seen = world
        .until(what, |seen| seen.handled(POISON) == 1 + BEHIND)
        .await;
    let events = seen.events(POISON);
    assert_eq!(events, (0..=BEHIND).collect::<Vec<_>>());
    assert!(!world.has_a_letter().await);
    drop(copies);
}
