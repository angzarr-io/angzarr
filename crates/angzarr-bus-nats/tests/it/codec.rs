//! The adapter's codec: a page published is a typed page (its event an
//! application's value), encoded to bytes inside the port, and a page
//! delivered is decoded inside the port, so the bus above it never holds
//! bytes. On the server the message is the event page's protobuf, as it
//! has always been.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::{
    Body, Codec, CodecError, Credit, Feed as _, Message, Opening, Page, PageBody, Publish as _,
    PullTransport as _, Scope, Start,
};
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_proto::v1::{Cover, EventPage, Sequence, Uuid};
use angzarr_proto::Any;
use prost::{Message as _, Name as _};

use crate::server::NatsServer;

/// The event of these checks: any prost message is an application's event
/// to the adapter; a `Uuid` is at hand.
type Event = Uuid;

/// A codec of the one event type, counting its encodes and decodes.
#[derive(Default)]
struct Counted {
    encodes: AtomicUsize,
    decodes: AtomicUsize,
}

impl Codec for Counted {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
        self.decodes.fetch_add(1, Ordering::SeqCst);
        let event = Event::decode(&any.value[..]).map_err(|error| CodecError::Undecodable {
            type_url: any.type_url.clone(),
            ext_err_txt: error.to_string(),
        })?;
        Ok(Message::new(any.type_url.clone(), event))
    }

    fn encode(&self, message: &Message) -> Result<Any, CodecError> {
        self.encodes.fetch_add(1, Ordering::SeqCst);
        let event = message
            .downcast_ref::<Event>()
            .ok_or_else(|| CodecError::Unencodable {
                type_url: message.type_url().to_string(),
            })?;
        Ok(Any {
            type_url: message.type_url().to_string(),
            value: event.encode_to_vec().into(),
        })
    }
}

fn stream() -> Cover {
    Cover {
        aggregate: "tally".to_string(),
        root: Some(Uuid {
            value: vec![7; 16].into(),
        }),
        ..Cover::default()
    }
}

/// The event `n`, typed.
fn event(n: u8) -> Event {
    Uuid {
        value: vec![n; 16].into(),
    }
}

/// A typed page at `sequence`, its event `event(n)`.
fn page(sequence: u64, n: u8) -> Page {
    Page {
        sequence: Some(Sequence {
            sequence,
            ..Sequence::default()
        }),
        meta: None,
        body: Some(PageBody::Event(Message::new(Event::type_url(), event(n)))),
    }
}

/// Why: the owner's ruling (typed delivery) puts the bytes inside the byte
/// transport. A publish that took bytes, or a delivery that carried them,
/// would make the bus and every handler above it encode and decode. The
/// adapter encodes once per page published and decodes once per page
/// delivered, through the application's codec, and the bus is handed the
/// application's value.
#[tokio::test]
async fn a_page_round_trips_through_the_codec_inside_the_port() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let codec = Arc::new(Counted::default());
    let transport = NatsTransport::new(client, Settings::default(), codec.clone());
    transport.ensure_stream().await.expect("the stream");
    let scope = Scope::aggregate("tally");
    let opening = Opening {
        name: "typed",
        scope: &scope,
        credit: Credit::new(NonZeroUsize::MIN),
        marks: &[],
        unmarked: Start::Beginning,
    };
    let feed = transport.open(opening).await.expect("opened");
    let stream = stream();
    transport
        .publish(&stream, &[page(0, 3)])
        .await
        .expect("published");
    assert_eq!(
        (
            codec.encodes.load(Ordering::SeqCst),
            codec.decodes.load(Ordering::SeqCst)
        ),
        (1, 0),
        "the publish encodes its page once, inside the port"
    );
    let next = tokio::time::timeout(Duration::from_secs(20), feed.next());
    let (_, delivery) = next.await.expect("delivered in time").expect("delivered");
    let Body::Event(page) = delivery.body else {
        panic!("the feed carries the event: {:?}", delivery.body);
    };
    let Some(PageBody::Event(message)) = &page.body else {
        panic!("an event page: {page:?}");
    };
    assert_eq!(message.downcast_ref::<Event>(), Some(&event(3)));
    assert_eq!(
        (
            codec.encodes.load(Ordering::SeqCst),
            codec.decodes.load(Ordering::SeqCst)
        ),
        (1, 1),
        "the delivery decodes its page once, inside the port"
    );
}

/// Why: the store's bytes and the broker's must stay as they are (no
/// persisted-format change): what JetStream holds of a typed page is the
/// event page's protobuf, its event under its type URL, as a host
/// reading the stream directly reads it.
#[tokio::test]
async fn on_the_server_a_typed_page_is_the_event_pages_protobuf() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let context = async_nats::jetstream::new(client.clone());
    let settings = Settings::default();
    let transport = NatsTransport::new(client, settings.clone(), Arc::new(Counted::default()));
    transport.ensure_stream().await.expect("the stream");
    transport
        .publish(&stream(), &[page(0, 5)])
        .await
        .expect("published");
    let held = context
        .get_stream(&settings.stream)
        .await
        .expect("the stream");
    let raw = held.get_raw_message(1).await.expect("the message");
    let expected = EventPage {
        sequence: Some(Sequence {
            sequence: 0,
            ..Sequence::default()
        }),
        meta: None,
        body: Some(angzarr_proto::v1::event_page::Body::Event(Any {
            type_url: Event::type_url(),
            value: event(5).encode_to_vec().into(),
        })),
    };
    assert_eq!(&raw.payload[..], &expected.encode_to_vec()[..]);
}

/// Why: each subscription has its own consumer, so each is delivered the
/// event's bytes; decoding them for each would be a decode per
/// subscription. The feeds share the transport's decoding: an event two
/// subscriptions are delivered is decoded once, and both are handed it.
#[tokio::test]
async fn an_event_every_subscription_is_delivered_is_decoded_once() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let codec = Arc::new(Counted::default());
    let transport = NatsTransport::new(client, Settings::default(), codec.clone());
    transport.ensure_stream().await.expect("the stream");
    let scope = Scope::aggregate("tally");
    let opening = |name| Opening {
        name,
        scope: &scope,
        credit: Credit::new(NonZeroUsize::MIN),
        marks: &[],
        unmarked: Start::Beginning,
    };
    let one = transport.open(opening("one")).await.expect("opened");
    let two = transport.open(opening("two")).await.expect("opened");
    transport
        .publish(&stream(), &[page(0, 4)])
        .await
        .expect("published");
    for feed in [&one, &two] {
        let next = tokio::time::timeout(Duration::from_secs(20), feed.next());
        let (_, delivery) = next.await.expect("delivered in time").expect("delivered");
        let Body::Event(page) = delivery.body else {
            panic!("the feed carries the event: {:?}", delivery.body);
        };
        let handed = page.event().expect("an event");
        assert_eq!(handed.downcast_ref::<Event>(), Some(&event(4)));
    }
    assert_eq!(
        codec.decodes.load(Ordering::SeqCst),
        1,
        "once, not per subscription"
    );
}
