//! The feed's ordering: what is offered when, over a state made by hand (no
//! connection: the channel is lazy and never dialled).

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use angzarr_bus::{Body, Delivery, OrderingKey};
use angzarr_ports::contract::page;
use angzarr_proto::v1::Cover;
use tonic::transport::Endpoint;

use super::*;

fn cover(domain: &str) -> Cover {
    Cover {
        domain: domain.to_string(),
        ..Cover::default()
    }
}

fn pushed(domain: &str, sequence: u64) -> Delivery {
    delivery(
        &cover(domain),
        sequence,
        Body::Event(Box::new(page(sequence, 1))),
    )
}

fn lane(domain: &str, cursor: u64, last: u64) -> (OrderingKey, Lane) {
    let cover = cover(domain);
    (
        OrderingKey::of(&cover),
        Lane {
            cover,
            cursor,
            last,
        },
    )
}

fn feed(store: &RemoteStore) -> Pushes<'static> {
    // The test owns the store for the feed's whole life, so it is leaked
    // into a static.
    let store: &'static RemoteStore = Box::leak(Box::new(store.clone()));
    Pushes {
        store,
        marks: BTreeMap::new(),
        unmarked: Start::Beginning,
        name: "view".to_string(),
        domains: vec!["a".to_string()],
        books: AsyncMutex::new(None),
        state: Mutex::default(),
        changed: Notify::new(),
    }
}

async fn pushes() -> Pushes<'static> {
    let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
    feed(&RemoteStore::new(channel, None))
}

fn with(feed: &Pushes<'_>, lanes: &[(OrderingKey, Lane)], queue: Vec<Delivery>) {
    let mut state = feed.state();
    for (key, l) in lanes {
        state.lanes.insert(
            key.clone(),
            Lane {
                cover: l.cover.clone(),
                cursor: l.cursor,
                last: l.last,
            },
        );
    }
    state.queue = queue.into_iter().map(|d| (d, None)).collect();
}

/// Why: a pushed event past the head its stream is still announced to must
/// wait for the announcement, or it would overtake the sequences before it.
#[tokio::test]
async fn a_pushed_event_past_the_announced_head_waits_for_the_announcement() {
    let feed = pushes().await;
    with(&feed, &[lane("a", 0, 2)], vec![pushed("a", 3)]);
    assert!(waits_for_lane(&feed.state().lanes, &pushed("a", 3)));
    // Nothing to offer from the queue; the lane announces sequence 0 first.
    let first = feed.ready().unwrap();
    assert_eq!(
        (first.sequence, matches!(first.body, Body::Reference)),
        (0, true)
    );
}

/// Why: only a sequence beyond the head waits; one the announcement reaches
/// (equal or below) is offered at once.
#[tokio::test]
async fn an_event_the_announcement_reaches_does_not_wait() {
    let feed = pushes().await;
    with(&feed, &[lane("a", 0, 2)], vec![]);
    let lanes = &feed.state().lanes;
    assert!(!waits_for_lane(lanes, &pushed("a", 2)));
    assert!(!waits_for_lane(lanes, &pushed("a", 1)));
    assert!(waits_for_lane(lanes, &pushed("a", 3)));
}

/// Why: a reference (an announced sequence) never waits on a lane, nor does
/// an event once its stream's announcement is finished, nor one of a stream
/// with no lane.
#[tokio::test]
async fn only_an_event_of_a_stream_still_owing_waits() {
    let feed = pushes().await;
    with(&feed, &[lane("a", 0, 2), lane("done", 5, 4)], vec![]);
    let lanes = &feed.state().lanes;
    let reference = delivery(&cover("a"), 9, Body::Reference);
    assert!(!waits_for_lane(lanes, &reference));
    assert!(!waits_for_lane(lanes, &pushed("done", 9)));
    assert!(!waits_for_lane(lanes, &pushed("other", 9)));
}

/// Why: a pushed event past the head is offered once the announcement has
/// reached the head.
#[tokio::test]
async fn a_waiting_event_is_offered_once_its_stream_is_announced() {
    let feed = pushes().await;
    with(&feed, &[lane("a", 0, 0)], vec![pushed("a", 1)]);
    let reference = feed.ready().unwrap();
    assert_eq!(reference.sequence, 0);
    assert!(
        feed.ready().is_err(),
        "the event waits for the reference out"
    );
    let key = reference.key.clone();
    feed.state().out.remove(&key);
    assert_eq!(feed.ready().unwrap().sequence, 1);
}

/// Why: one delivery of a stream is out at a time: a queued delivery of a
/// stream with one out is not offered.
#[tokio::test]
async fn a_stream_with_a_delivery_out_is_offered_no_other() {
    let feed = pushes().await;
    let queued = pushed("a", 4);
    with(&feed, &[], vec![queued.clone()]);
    feed.state().out = BTreeSet::from([queued.key.clone()]);
    assert!(feed.ready().is_err());
    feed.state().out.clear();
    assert_eq!(feed.ready().unwrap().sequence, 4);
}

/// Why: a delivery held for later keeps its stream in order: the lane does
/// not announce past it, and a pushed event waiting on the announcement does
/// not hold the announcement back.
#[tokio::test]
async fn a_held_delivery_blocks_its_lane_but_a_waiting_event_does_not() {
    let feed = pushes().await;
    let held = pushed("a", 1);
    with(&feed, &[lane("a", 2, 4)], vec![]);
    let when = Instant::now() + Duration::from_secs(60);
    feed.state().queue.push_back((held, Some(when)));
    assert_eq!(
        feed.ready().unwrap_err(),
        Some(when),
        "the lane stays behind it"
    );

    let feed = pushes().await;
    with(&feed, &[lane("a", 2, 4)], vec![pushed("a", 9)]);
    let announced = feed.ready().unwrap();
    assert!(matches!(announced.body, Body::Reference));
    assert_eq!(announced.sequence, 2);
}

/// Why: a later event of a stream must not overtake its held predecessor
/// before the predecessor's delay: the hub would recover the held sequence
/// at once and spend its retry cap in milliseconds. Other streams are not
/// held back by it.
#[tokio::test]
async fn an_event_behind_a_held_delivery_of_its_stream_waits_for_its_delay() {
    let feed = pushes().await;
    let held = pushed("a", 1);
    let behind = pushed("a", 2);
    let other = pushed("b", 0);
    with(&feed, &[], vec![behind]);
    let when = Instant::now() + Duration::from_secs(60);
    feed.state().queue.push_front((held, Some(when)));
    assert_eq!(
        feed.ready().unwrap_err(),
        Some(when),
        "sequence 2 waits behind the held 1"
    );

    feed.state().queue.push_back((other, None));
    assert_eq!(
        feed.ready().unwrap().key,
        OrderingKey::of(&cover("b")),
        "another stream goes on"
    );
}

/// Why: a follower that kept reading while its handler is stuck would queue
/// pushed books without bound; at its credit's worth unhandled it must stop
/// reading the call (so its window closes and the writer's bound takes
/// over), and read again once a delivery has been handed out (C-0939).
#[tokio::test]
async fn a_run_holding_its_credit_of_unhandled_events_reads_no_further() {
    let feed = pushes().await;
    let held = CREDIT as usize;
    with(
        &feed,
        &[],
        (0..held as u64 - 1).map(|n| pushed("a", n)).collect(),
    );
    assert!(!feed.holds_credit(), "one place left");
    feed.pushed(angzarr_proto::v1::EventBook {
        cover: Some(cover("a")),
        pages: vec![page(held as u64, 1)],
        ..Default::default()
    });
    assert!(feed.holds_credit(), "its credit's worth waits");
    feed.ready().expect("a delivery is handed out");
    assert!(!feed.holds_credit(), "a place was freed");
}
