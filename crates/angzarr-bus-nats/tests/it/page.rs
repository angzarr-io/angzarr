//! What the adapter makes of a page: on the server its message is the event
//! page's protobuf.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use angzarr_bus::{Publish as _, PublishFailure as _, PublishFault};
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_ports::tombstone;
use angzarr_proto::v1::{event_page, Cover, EventMeta, EventPage, Sequence, Serialization, Uuid};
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
        serialization: None,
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
    let object = payload::made(Uuid::type_url(), event.clone(), move |event: &Uuid| {
        counted.fetch_add(1, Ordering::SeqCst);
        event.encode_to_vec().into()
    });
    let published = transport.publish(&stream(), &[page(object)]).await;
    published.expect("published");
    assert_eq!(encoded.load(Ordering::SeqCst), 1);
    let held = context.get_stream(&settings.stream).await;
    let held = held.expect("the stream");
    let raw = held.get_raw_message(1).await.expect("the message");
    let expected = page(Any::from_msg(&event).expect("packs"));
    assert_eq!(raw.payload[..], expected.encode_to_vec()[..]);
}

/// Why (PLATFORM-FORMAT-001, ruling 743): other programs read the stream too, and know by this
/// header alone how the content is written, protobuf included. An event that is announced names
/// what its content is written in at its source, and a deleted stream's last is angzarr's own.
#[tokio::test]
async fn on_the_server_every_message_names_the_format_of_its_content() {
    let server = NatsServer::set_to("max_payload: 16384\n");
    let client = async_nats::connect(server.url()).await.expect("connected");
    let context = async_nats::jetstream::new(client.clone());
    let settings = Settings::default();
    let transport = NatsTransport::new(client, settings.clone());
    transport.ensure_stream().await.expect("the stream");
    let event = |sequence, size| EventPage {
        sequence: Some(Sequence { sequence }),
        ..page(Any {
            type_url: "/test.tally.Counted".to_string(),
            value: vec![1; size].into(),
        })
    };
    let theirs = |page| EventPage {
        serialization: Some(Serialization {
            format: "a format of their own".to_string(),
        }),
        ..page
    };
    let pages = [
        event(0, 1),
        theirs(event(1, 1)),
        theirs(event(2, 32 * 1024)),
        tombstone::page(3, EventMeta::default()),
    ];
    let published = transport.publish(&stream(), &pages).await;
    published.expect("published");
    let held = context.get_stream(&settings.stream).await;
    let held = held.expect("the stream");
    let mut names = Vec::new();
    for at in 1..=4 {
        let message = held.get_raw_message(at).await.expect("the message");
        let named = message.headers.get("angzarr-format");
        names.push(named.expect("it is named").to_string());
    }
    let theirs = "a format of their own";
    assert_eq!(names, ["protobuf", theirs, theirs, "protobuf"]);
}

/// Why: a name that no header can hold would go unsaid, and then every receiver would take the
/// message for a damaged one, for ever. Its publisher is told instead.
#[tokio::test]
async fn a_format_that_no_header_can_name_is_refused() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let transport = NatsTransport::new(client, Settings::default());
    transport.ensure_stream().await.expect("the stream");
    let page = EventPage {
        serialization: Some(Serialization {
            format: "two\r\nlines".to_string(),
        }),
        ..page(Any::default())
    };
    let refused = transport.publish(&stream(), &[page]).await;
    let refused = refused.expect_err("it cannot be named");
    assert_eq!(refused.fault(), PublishFault::Refused, "{refused}");
}
