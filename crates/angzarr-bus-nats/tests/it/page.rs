//! What the adapter makes of a page: on the server its message is the event
//! page's protobuf.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_bus::Publish as _;
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_proto::v1::{event_page, Cover, EventPage, Sequence, Uuid};
use angzarr_proto::{payload, Any};
use prost::{Message as _, Name as _};

use crate::server::NatsServer;

fn stream() -> Cover {
    Cover {
        aggregate: "tally".to_string(),
        root: Some(Uuid {
            value: vec![7; 16].into(),
        }),
        ..Cover::default()
    }
}

/// The page of `event`.
fn page(event: Any) -> EventPage {
    EventPage {
        sequence: Some(Sequence { sequence: 0 }),
        meta: None,
        body: Some(event_page::Body::Event(event)),
    }
}

/// Why: the store's bytes and the broker's must stay as they are (no
/// persisted-format change): what JetStream holds of an event that is still the
/// object its handler made is the event page's protobuf, its event under its type
/// URL, as a host reading the stream directly reads it.
#[tokio::test]
async fn on_the_server_an_object_is_the_event_pages_protobuf_encoded_once() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let context = async_nats::jetstream::new(client.clone());
    let settings = Settings::default();
    let transport = NatsTransport::new(client, settings.clone());
    transport.ensure_stream().await.expect("the stream");
    let event = Uuid {
        value: vec![5; 16].into(),
    };
    let encoded = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&encoded);
    let object = payload::made(
        Uuid::type_url(),
        event.clone(),
        None,
        move |event: &Uuid| {
            counted.fetch_add(1, Ordering::SeqCst);
            event.encode_to_vec().into()
        },
    );
    let published = transport.publish(&stream(), &[page(object)]).await;
    published.expect("published");
    assert_eq!(encoded.load(Ordering::SeqCst), 1);
    let held = context.get_stream(&settings.stream).await;
    let held = held.expect("the stream");
    let raw = held.get_raw_message(1).await.expect("the message");
    let expected = page(Any::from_msg(&event).expect("packs"));
    assert_eq!(raw.payload[..], expected.encode_to_vec()[..]);
}
