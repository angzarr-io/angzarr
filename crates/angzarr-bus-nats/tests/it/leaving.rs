//! A copy of a handler that lets its consumer go while events come, as each does at a
//! release.

use std::collections::HashSet;
use std::time::Duration;

use angzarr_bus::event_hub::{Answer, Brought, Feed as _, StreamKey};
use angzarr_bus::Scope;
use angzarr_bus_nats::{DurableFeed, Settings};
use tokio::sync::{oneshot, watch};

use crate::world::{time, World, CONSUMER, LEDGER};

/// The events handled, by whichever copy: each its stream and its sequence.
type Handled = watch::Sender<HashSet<(StreamKey, u64)>>;

async fn feed(world: &World) -> DurableFeed {
    let scope = Scope::aggregate(LEDGER);
    let feed = world.transport.feed(CONSUMER, &scope, time()).await;
    feed.map_err(|error| error.to_string()).expect("a feed")
}

/// A copy, which has the first `most` events that `feed` brings in hand until it is told to
/// leave, and handles the others.
async fn copy(feed: DurableFeed, most: usize, handled: Handled, mut leaves: oneshot::Receiver<()>) {
    let mut in_hand = Vec::new();
    loop {
        let brought = tokio::select! {
            biased;
            _ = &mut leaves => break,
            brought = feed.next() => brought.map_err(|error| error.to_string()),
        };
        let Brought::Notice(notice) = brought.expect("its connection stands") else {
            panic!("a message of an event");
        };
        let ticket = notice.ticket.expect("a broker's");
        if in_hand.len() < most {
            in_hand.push(ticket);
            continue;
        }
        handled.send_modify(|handled| {
            handled.insert((notice.stream, notice.head - 1));
        });
        let answered = feed.answer(ticket, Answer::Done).await;
        answered.expect("its connection stands");
    }
    feed.leave().await.expect("its connection stands");
    for ticket in in_hand {
        let answered = feed.answer(ticket, Answer::Left).await;
        answered.expect("its connection stands");
    }
}

/// Why: a release replaces every copy while customers order. The server gives a message
/// that has no answer to another copy after half a minute by default, those too that it
/// had just sent to the one that left. Each is another copy's within moments instead.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_copy_has_in_hand_or_on_its_way_as_it_leaves_is_another_copys_at_once() {
    const DEPARTURES: u64 = 15;
    const STREAMS: u8 = 8;
    const EACH: u64 = 10;
    let world = World::new(Settings::default()).await;
    let handled = watch::channel(HashSet::new()).0;
    for departure in 0..DEPARTURES {
        let (leave, leaves) = oneshot::channel();
        let leaving = tokio::spawn(copy(feed(&world).await, 20, handled.clone(), leaves));
        let publishing = async {
            for _ in 0..EACH {
                for root in 1..=STREAMS {
                    world.write(root, 1).await;
                }
            }
        };
        // At another moment each time, in the midst of them.
        let told = async {
            tokio::time::sleep(Duration::from_millis(3 + 2 * departure)).await;
            leave.send(()).expect("it is there");
        };
        tokio::join!(publishing, told);
        leaving.await.expect("it left");

        let (stop, stops) = oneshot::channel();
        let next = tokio::spawn(copy(feed(&world).await, 0, handled.clone(), stops));
        let all = (departure + 1) * EACH * u64::from(STREAMS);
        let mut seen = handled.subscribe();
        let every = seen.wait_for(|handled| handled.len() as u64 == all);
        let every = tokio::time::timeout(Duration::from_secs(10), every).await;
        assert!(every.is_ok(), "one waits, after departure {departure}");
        stop.send(()).expect("it is there");
        next.await.expect("it stopped");
    }
}
