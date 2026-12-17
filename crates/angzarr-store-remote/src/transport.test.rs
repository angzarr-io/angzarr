//! The feed: what it subscribes to and from where, what it offers when, and
//! how it goes on when a subscription ends; against a scripted writer, or
//! over a state made by hand (no connection: the channel is lazy and never
//! dialled).

use std::time::Duration;

use angzarr_bus::{Body, Credit, Delivery, OrderingKey, Scope};
use angzarr_ports::contract::{edition_stream, page};
use angzarr_proto::v1::{Cover, EventBook};
use angzarr_proto_transport_distributed::v1::AggregateFrom;
use tonic::transport::Endpoint;

use super::*;
use crate::on_tokio::OnTokio;
use crate::writer::{Asked, Then, Writer};

/// How long a test waits for what must not come.
const QUIET: Duration = Duration::from_millis(300);

fn cover(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(angzarr_proto::v1::Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

fn opening<'a>(scope: &'a Scope, marks: &'a [(Cover, u64)], unmarked: Start) -> Opening<'a> {
    Opening {
        name: "remote-test",
        scope,
        credit: Credit::new(std::num::NonZeroUsize::new(2).unwrap()),
        marks,
        unmarked,
    }
}

fn book(stream: &Cover, sequences: std::ops::Range<u64>) -> EventBook {
    EventBook {
        cover: Some(stream.clone()),
        pages: sequences.map(|s| page(s, 1)).collect(),
        ..EventBook::default()
    }
}

/// A subscription to every stream of `aggregate`, on every timeline (no
/// `OneEdition`), from `seen`.
fn subscribed(aggregate: &str, seen: &[(&Cover, u64)]) -> Asked {
    Asked::Subscribe(AggregateFrom {
        aggregate: aggregate.to_string(),
        seen: seen.iter().map(|(c, next)| cursor(c, *next)).collect(),
        edition: None,
    })
}

fn subscriptions(writer: &Writer) -> Vec<Asked> {
    (writer.asked().into_iter())
        .filter(|asked| matches!(asked, Asked::Subscribe(_)))
        .collect()
}

/// The interceptor of [`RemoteStore::new`]'s store.
type Plain = fn(tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status>;

/// A feed over a store never dialled, with `queue` waiting, on the
/// default settings.
fn books(queue: Vec<Delivery>) -> Books<'static, Plain> {
    books_with(queue, SubscribeSettings::default())
}

/// A feed over a store never dialled, with `queue` waiting, on `settings`.
fn books_with(queue: Vec<Delivery>, settings: SubscribeSettings) -> Books<'static, Plain> {
    let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
    // The test owns the store for the feed's whole life, so it is leaked
    // into a static.
    let store: &'static RemoteStore = Box::leak(Box::new(RemoteStore::new(channel)));
    let state = State {
        queue: queue.into_iter().map(|d| (d, None)).collect(),
        ..State::default()
    };
    Books {
        store,
        aggregates: Vec::new(),
        calls: AsyncMutex::new(StreamMap::new()),
        state: Mutex::new(state),
        changed: Notify::new(),
        settings,
        time: Box::leak(Box::new(OnTokio::new())),
        codec: &angzarr_bus::Opaque,
    }
}

fn received(aggregate: &str, sequence: u64) -> Delivery {
    delivery(
        &cover(aggregate, 1),
        page(sequence, 1),
        &angzarr_bus::Opaque,
    )
}

/// Why: an edition forked after a run opened is a timeline no listing at
/// the open knew of, so a run subscribed edition by edition would never
/// reach it. A scope is subscribed aggregate by aggregate, each once on
/// every timeline (`AggregateFrom` with no `OneEdition`, decision 14.142:
/// an edition forked later included, each edition stream from its fork),
/// each stream from its own mark: an edition's sequences are apart from
/// main's.
#[tokio::test]
async fn a_run_subscribes_each_aggregate_once_on_every_timeline_from_its_own_marks() {
    let writer = Writer::default();
    let (a, ax, b) = (
        cover("a", 1),
        edition_stream("a", 1, "x").to_cover(),
        cover("b", 2),
    );
    for stream in [&a, &ax, &b] {
        writer.holds(stream.clone(), vec![page(0, 1)]);
    }
    let store = writer.serve().await;
    let scope = Scope::of("a", &["b"]);
    let marks = [(a.clone(), 3), (ax.clone(), 1)];
    Subscribed {
        store,
        settings: SubscribeSettings::default(),
        time: Arc::new(OnTokio::new()),
        codec: Arc::new(angzarr_bus::Opaque),
    }
    .open(opening(&scope, &marks, Start::Beginning))
    .await
    .unwrap();
    assert_eq!(
        writer.asked(),
        [subscribed("a", &[(&a, 3), (&ax, 1)]), subscribed("b", &[]),]
    );
}

/// Why: a subscriber opened "now" takes only what commits after it is
/// attached: a stream it holds no mark on is subscribed from the head the
/// writer holds when listed, a marked one from its mark.
#[tokio::test]
async fn opened_now_an_unmarked_stream_is_subscribed_from_its_head() {
    let writer = Writer::default();
    let (one, two) = (cover("a", 1), cover("a", 2));
    writer.holds(one.clone(), vec![page(0, 1), page(1, 1)]);
    writer.holds(two.clone(), vec![page(0, 1)]);
    let store = writer.serve().await;
    let scope = Scope::aggregate("a");
    let marks = [(one.clone(), 1)];
    Subscribed {
        store,
        settings: SubscribeSettings::default(),
        time: Arc::new(OnTokio::new()),
        codec: Arc::new(angzarr_bus::Opaque),
    }
    .open(opening(&scope, &marks, Start::Now))
    .await
    .unwrap();
    assert_eq!(
        subscriptions(&writer),
        [subscribed("a", &[(&one, 1), (&two, 1)])]
    );
}

/// Why: what the writer sends is delivered event by event in its stream's
/// order, and what a subscription sends again below what was received (a
/// resubscription's overlap) is not queued twice.
#[tokio::test]
async fn received_events_are_delivered_in_order_and_a_repeat_is_dropped() {
    let writer = Writer::default();
    let a = cover("a", 1);
    writer.answers(vec![book(&a, 0..2)], Then::Hold);
    let store = writer.serve().await;
    let scope = Scope::aggregate("a");
    let transport = Subscribed {
        store,
        settings: SubscribeSettings::default(),
        time: Arc::new(OnTokio::new()),
        codec: Arc::new(angzarr_bus::Opaque),
    };
    let feed = transport
        .open(opening(&scope, &[], Start::Beginning))
        .await
        .unwrap();
    for expected in 0..2 {
        let (token, delivery) = feed.next().await.unwrap();
        assert_eq!(delivery.sequence, expected);
        assert!(matches!(delivery.body, Body::Event(_)));
        feed.settle(token, Settle::Handled).await.unwrap();
    }
    feed.received(book(&a, 0..3));
    let queued: Vec<u64> = (feed.state().queue.iter())
        .map(|(d, _)| d.sequence)
        .collect();
    assert_eq!(queued, [2], "only what was not received");
}

/// Why: a writer drops a subscriber that stops reading, and a connection
/// can end; neither fails the run: it subscribes again from the next
/// sequence of each stream it has not received, losing nothing.
#[tokio::test]
async fn an_ended_subscription_resubscribes_from_what_was_received() {
    let writer = Writer::default();
    let a = cover("a", 1);
    writer.answers(vec![book(&a, 0..2)], Then::End);
    let store = writer.serve().await;
    let scope = Scope::aggregate("a");
    let transport = Subscribed {
        store,
        settings: SubscribeSettings::default(),
        time: Arc::new(OnTokio::new()),
        codec: Arc::new(angzarr_bus::Opaque),
    };
    let feed = transport
        .open(opening(&scope, &[], Start::Beginning))
        .await
        .unwrap();
    for _ in 0..2 {
        let (token, _) = feed.next().await.unwrap();
        feed.settle(token, Settle::Handled).await.unwrap();
    }
    let waited = tokio::time::timeout(QUIET, feed.next()).await;
    assert!(waited.is_err(), "nothing more is sent");
    assert_eq!(
        subscriptions(&writer),
        [subscribed("a", &[]), subscribed("a", &[(&a, 2)])]
    );
}

/// Why (C-0956): a writer drops a subscriber that stopped reading,
/// RESOURCE_EXHAUSTED `DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW`; the run is
/// not failed by it but subscribes again from the next sequence of each
/// stream it received, losing nothing (EventStoreDB's model).
#[tokio::test]
async fn a_subscription_dropped_too_slow_resubscribes_from_its_cursors() {
    let writer = Writer::default();
    let a = cover("a", 1);
    writer.answers(vec![book(&a, 0..3)], Then::TooSlow);
    writer.answers(vec![book(&a, 3..4)], Then::Hold);
    let store = writer.serve().await;
    let scope = Scope::aggregate("a");
    let transport = Subscribed {
        store,
        settings: SubscribeSettings::default(),
        time: Arc::new(OnTokio::new()),
        codec: Arc::new(angzarr_bus::Opaque),
    };
    let feed = transport
        .open(opening(&scope, &[], Start::Beginning))
        .await
        .unwrap();
    let mut sequences = Vec::new();
    for _ in 0..4 {
        let (token, _) = feed.next().await.unwrap();
        sequences.push(token.sequence);
        feed.settle(token, Settle::Handled).await.unwrap();
    }
    assert_eq!(sequences, [0, 1, 2, 3], "nothing lost, nothing repeated");
    assert_eq!(
        subscriptions(&writer),
        [subscribed("a", &[]), subscribed("a", &[(&a, 3)])]
    );
}

/// Why: a subscriber the writer will no longer have is told so, not
/// retried for ever: the run's next delivery is the refusal.
#[tokio::test]
async fn a_refused_resubscription_ends_the_run_in_an_error() {
    let writer = Writer::default();
    let a = cover("a", 1);
    writer.answers(vec![book(&a, 0..1)], Then::End);
    writer.answers(Vec::new(), Then::Refuse);
    let store = writer.serve().await;
    let scope = Scope::aggregate("a");
    let transport = Subscribed {
        store,
        settings: SubscribeSettings::default(),
        time: Arc::new(OnTokio::new()),
        codec: Arc::new(angzarr_bus::Opaque),
    };
    let feed = transport
        .open(opening(&scope, &[], Start::Beginning))
        .await
        .unwrap();
    let (token, _) = feed.next().await.unwrap();
    feed.settle(token, Settle::Handled).await.unwrap();
    let refused = tokio::time::timeout(QUIET, feed.next()).await;
    assert!(matches!(refused, Ok(Err(StoreError::Unavailable { .. }))));
}

/// Why: one delivery of a stream is out at a time: a queued delivery of a
/// stream with one out is not offered; another stream's is.
#[tokio::test]
async fn a_stream_with_a_delivery_out_is_offered_no_other() {
    let feed = books(vec![received("a", 4), received("b", 0)]);
    feed.state().out = BTreeSet::from([OrderingKey::of(&cover("a", 1))]);
    assert_eq!(feed.ready().unwrap().key, OrderingKey::of(&cover("b", 1)));
    assert!(feed.ready().is_err(), "b is out now, a still is");
    feed.state().out.clear();
    assert_eq!(feed.ready().unwrap().sequence, 4);
}

/// Why: a later event of a stream must not overtake its held predecessor
/// before the predecessor's delay: the hub would recover the held sequence
/// at once and spend its retry cap in milliseconds. Other streams are not
/// held back by it.
#[tokio::test]
async fn an_event_behind_a_held_delivery_of_its_stream_waits_for_its_delay() {
    let feed = books(vec![received("a", 2)]);
    let when = feed
        .time
        .now()
        .checked_add(Duration::from_secs(60))
        .expect("in range");
    feed.state()
        .queue
        .push_front((received("a", 1), Some(when)));
    assert_eq!(
        feed.ready().unwrap_err(),
        Some(when),
        "sequence 2 waits behind the held 1"
    );
    feed.state().queue.push_back((received("b", 0), None));
    assert_eq!(
        feed.ready().unwrap().key,
        OrderingKey::of(&cover("b", 1)),
        "another stream goes on"
    );
}

/// Why: a held delivery is offered again once its delay has passed, ahead
/// of what its stream received after it.
#[tokio::test]
async fn a_held_delivery_is_offered_again_first_once_due() {
    let feed = books(vec![received("a", 2)]);
    let (token, _) = (received("a", 1), ());
    feed.state().out.insert(token.key.clone());
    feed.settle(
        token,
        Settle::Held {
            after: Some(Duration::ZERO),
        },
    )
    .await
    .unwrap();
    assert_eq!(feed.ready().unwrap().sequence, 1);
}

/// Why: a subscriber that kept reading while its handler is stuck would
/// queue received events without bound; at its hold unhandled it must stop
/// reading (so the transport's flow control closes and the writer drops it
/// as too slow), and read again once a delivery has been handed out.
#[tokio::test]
async fn a_run_holding_enough_unhandled_events_reads_no_further() {
    let hold = SubscribeSettings::default().hold.get() as u64;
    let feed = books((0..hold - 1).map(|n| received("a", n)).collect());
    feed.state()
        .received
        .insert(OrderingKey::of(&cover("a", 1)), (cover("a", 1), hold - 1));
    assert!(!feed.holds_enough(), "one place left");
    feed.received(book(&cover("a", 1), hold - 1..hold));
    assert!(feed.holds_enough(), "enough waits");
    feed.ready().expect("a delivery is handed out");
    assert!(!feed.holds_enough(), "a place was freed");
}

/// Why: the settings a host does not set are the transport's documented
/// defaults, so a host that sets none sees the flow it always had: 64
/// events held unhandled, a held delivery offered again after 50 ms.
#[test]
fn the_default_settings_hold_64_and_offer_a_held_delivery_after_50ms() {
    let settings = SubscribeSettings::default();
    assert_eq!(settings.hold.get(), 64);
    assert_eq!(settings.held, Duration::from_millis(50));
}

/// Why: how much a subscriber holds before the writer drops it as too
/// slow is the host's trade of memory against resubscribes (finding F24):
/// a run on the host's settings stops reading at the hold it was given.
#[tokio::test]
async fn a_run_stops_reading_at_the_hold_its_host_set() {
    let settings = SubscribeSettings {
        hold: std::num::NonZeroUsize::new(2).unwrap(),
        ..SubscribeSettings::default()
    };
    let feed = books_with(vec![received("a", 0)], settings);
    feed.state()
        .received
        .insert(OrderingKey::of(&cover("a", 1)), (cover("a", 1), 1));
    assert!(!feed.holds_enough(), "one place left");
    feed.received(book(&cover("a", 1), 1..2));
    assert!(feed.holds_enough(), "two wait: the host's hold");
}

/// Why: how soon a delivery held without a delay of its own comes back is
/// the host's to set (finding F24): it is offered again no sooner than the
/// host's `held` after its settlement.
#[tokio::test]
async fn a_delivery_held_without_a_delay_waits_the_hosts_held() {
    let held = Duration::from_secs(3600);
    let settings = SubscribeSettings {
        held,
        ..SubscribeSettings::default()
    };
    let feed = books_with(Vec::new(), settings);
    let token = received("a", 1);
    feed.state().out.insert(token.key.clone());
    let settled = feed.time.now();
    feed.settle(token, Settle::Held { after: None })
        .await
        .unwrap();
    let due = feed.ready().unwrap_err().expect("held until due");
    assert!(
        due >= settled.checked_add(held).expect("in range"),
        "held for the host's held"
    );
}

/// Why: a held delivery's delay is the bus's retry policy's, the host's to
/// set, and a policy with no ceiling (`max: Duration::MAX`) gives a delay
/// past any instant the clock holds. Adding it to now panics, and in a
/// release build (`panic = "abort"`) ends the process: such a delivery is
/// held as long as an instant can be.
#[tokio::test]
async fn a_delay_past_any_instant_holds_the_delivery_as_long_as_one_can() {
    let feed = books(Vec::new());
    let token = received("a", 1);
    feed.state().out.insert(token.key.clone());
    let settled = feed.time.now();
    feed.settle(
        token,
        Settle::Held {
            after: Some(Duration::MAX),
        },
    )
    .await
    .unwrap();
    let due = feed.ready().unwrap_err().expect("held until due");
    let year = Duration::from_secs(365 * 24 * 3600);
    assert!(
        due >= settled.checked_add(year).expect("in range"),
        "held far off: {due:?}"
    );
}

/// Why: a writer that ends a subscription again and again with nothing
/// new between (its live reads failing while it still answers the call)
/// is not dropping a slow subscriber. Subscribed again at once each time,
/// the run would spin at network speed, and the host would never be told
/// why. Each end in a row waits the host's resubscription policy's next
/// delay, and at its cap the run ends in the writer's status.
#[tokio::test]
async fn a_subscription_ended_again_and_again_backs_off_then_ends_the_run_in_its_status() {
    let writer = Writer::default();
    for _ in 0..4 {
        writer.answers(Vec::new(), Then::TooSlow);
    }
    let store = writer.serve().await;
    let scope = Scope::aggregate("a");
    let settings = SubscribeSettings {
        resubscribe: angzarr_bus::RetryPolicy {
            cap: Some(2),
            backoff: angzarr_bus::Backoff {
                initial: Duration::from_millis(20),
                multiplier: 2.0,
                max: Duration::from_millis(40),
                jitter: 0.0,
            },
        },
        ..SubscribeSettings::default()
    };
    let transport = Subscribed {
        store,
        settings,
        time: Arc::new(OnTokio::new()),
        codec: Arc::new(angzarr_bus::Opaque),
    };
    let feed = transport
        .open(opening(&scope, &[], Start::Beginning))
        .await
        .unwrap();
    let began = tokio::time::Instant::now();
    let ended = tokio::time::timeout(Duration::from_secs(5), feed.next()).await;
    let Ok(Err(StoreError::Unavailable { cause, .. })) = ended else {
        panic!("the run ends in the writer's status, not {ended:?}");
    };
    assert!(
        cause.to_string().contains("SUBSCRIBER_TOO_SLOW"),
        "the writer's status: {cause}"
    );
    assert_eq!(
        subscriptions(&writer).len(),
        3,
        "subscribed, then again at each end below the cap"
    );
    let waited = began.elapsed();
    assert!(
        waited >= Duration::from_millis(60),
        "backed off: {waited:?}"
    );
}
