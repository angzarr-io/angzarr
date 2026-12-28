//! A connection lost, and a copy's end.

use std::time::Duration;

use crate::door::Door;
use crate::world::World;

/// Why (BUS-FEED-003, C-2369): the connection breaks while a copy is at some events, holds
/// others, has given messages back, and has answered what the server did not hear. The
/// server brings all of it again, the copy goes on over a new connection that its host opens, and each
/// event is still saved once and in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_lost_again_and_again_with_answers_pending_loses_nothing() {
    const STREAMS: u8 = 10;
    const EACH: u64 = 40;
    const FAILS: u8 = 1;
    let door = Door::new().await;
    let mut world = World::new().await;
    world.works = Duration::from_millis(5);
    world.pause = Duration::from_millis(200);
    world.fails(FAILS);
    let _copy = world.copy_by(door.port()).await;
    for root in 1..=STREAMS {
        world.write(root, EACH).await;
    }
    for breaks in 1..=4 {
        let so_far = breaks * 40;
        let handled = |seen: &crate::world::Seen| seen.by(0) >= so_far;
        world.until("it goes on", handled).await;
        door.breaks();
    }
    world.mended(FAILS);
    let all = |seen: &crate::world::Seen| (1..=STREAMS).all(|root| seen.handled(root) >= EACH);
    let seen = world.until("every event", all).await;
    for root in 1..=STREAMS {
        assert_eq!(seen.events(root), (0..EACH).collect::<Vec<_>>(), "{root}");
    }
}

/// Why (C-2369): a copy dies in the middle of its work, and what it held goes to the
/// other at once: the server sees the connection end, and waits for nothing.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_dead_copy_held_goes_to_the_other() {
    const STREAMS: u8 = 20;
    const EACH: u64 = 10;
    let mut world = World::new().await;
    // Far from done when it dies: it holds all of it.
    world.works = Duration::from_millis(100);
    for root in 1..=STREAMS {
        world.write(root, EACH).await;
    }
    let one = world.copy().await;
    world.until("it is at work", |seen| seen.by(0) > 5).await;
    let _other = world.copy().await;
    one.dies().await;
    let all = |seen: &crate::world::Seen| (1..=STREAMS).all(|root| seen.handled(root) >= EACH);
    let seen = world.until("every event", all).await;
    for root in 1..=STREAMS {
        assert_eq!(seen.events(root), (0..EACH).collect::<Vec<_>>(), "{root}");
    }
    assert!(seen.by(1) > 100, "{} by the other", seen.by(1));
}
