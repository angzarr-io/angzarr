//! The adapter's codec: a page published is a typed page (its event an
//! application's value), encoded to bytes inside the port. On the server the
//! message is the event page's protobuf.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_bus::{Codec, CodecError, Message, Page, PageBody, Publish as _};
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_proto::v1::{Cover, EventPage, Sequence, Uuid};
use angzarr_proto::Any;
use prost::{Message as _, Name as _};

use crate::server::NatsServer;

/// The event of these checks: any prost message is an application's event
/// to the adapter; a `Uuid` is at hand.
type Event = Uuid;

/// A codec of the one event type, counting its encodes.
#[derive(Default)]
struct Counted {
    encodes: AtomicUsize,
}

impl Codec for Counted {
    fn decode(&self, any: &Any) -> Result<Message, CodecError> {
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

/// Why: the store's bytes and the broker's must stay as they are (no
/// persisted-format change): what JetStream holds of a typed page is the
/// event page's protobuf, its event under its type URL, as a host
/// reading the stream directly reads it. The adapter encodes it, once,
/// inside the port: a publish that took bytes would make every caller encode.
#[tokio::test]
async fn on_the_server_a_typed_page_is_the_event_pages_protobuf_encoded_once() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let context = async_nats::jetstream::new(client.clone());
    let settings = Settings::default();
    let codec = Arc::new(Counted::default());
    let transport = NatsTransport::new(client, settings.clone(), codec.clone());
    transport.ensure_stream().await.expect("the stream");
    transport
        .publish(&stream(), &[page(0, 5)])
        .await
        .expect("published");
    assert_eq!(codec.encodes.load(Ordering::SeqCst), 1);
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
