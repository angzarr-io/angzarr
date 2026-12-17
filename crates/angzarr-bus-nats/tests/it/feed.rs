//! The live feed over a real nats-server: what it does with a message on
//! its subjects that it cannot read.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::{Credit, Feed as _, Opening, PullTransport as _, Scope, Start};
use angzarr_bus_nats::{NatsTransport, Settings};
use angzarr_proto::v1::{EventPage, Sequence};
use angzarr_proto::Any;
use prost::Message as _;

use crate::server::NatsServer;

/// The subject of the `tally` stream whose root is sixteen 7s, under the
/// default prefix: `<prefix>.<aggregate>.<edition>.<root>`, the edition
/// absent.
const SUBJECT: &str = "angzarr.~tally._.~07070707070707070707070707070707";

/// Why (silent-error audit F3): a message on the feed's own subjects that
/// does not decode as an event page (an envelope changed, corruption, a
/// prefix shared with another writer) is terminated, never handed to the
/// bus: the store is where events are. Its event waits for its stream's
/// next event or the next catch-up, so a chain whose trigger it was can
/// stall, and nothing said so. The termination is logged at warn, naming
/// the subject and the JetStream stream, and the feed goes on to the next
/// message.
#[tokio::test]
async fn a_message_the_feed_cannot_read_is_terminated_and_logged() {
    let server = NatsServer::start();
    let client = async_nats::connect(server.url()).await.expect("connected");
    let context = async_nats::jetstream::new(client.clone());
    let settings = Settings::default();
    let transport = NatsTransport::new(client, settings.clone(), Arc::new(angzarr_bus::Opaque));
    transport.ensure_stream().await.expect("the stream");
    let scope = Scope::aggregate("tally");
    let opening = Opening {
        name: "unreadable",
        scope: &scope,
        credit: Credit::new(NonZeroUsize::MIN),
        marks: &[],
        unmarked: Start::Beginning,
    };
    let feed = transport.open(opening).await.expect("opened");
    let garbage: &'static [u8] = &[0xff, 0xff, 0xff];
    let readable = EventPage {
        sequence: Some(Sequence {
            sequence: 1,
            ..Sequence::default()
        }),
        meta: None,
        body: Some(angzarr_proto::v1::event_page::Body::Event(Any {
            type_url: "type.googleapis.com/toy.Tallied".to_string(),
            value: Vec::new().into(),
        })),
    };
    for payload in [garbage.to_vec(), readable.encode_to_vec()] {
        let published = context.publish(SUBJECT, payload.into()).await;
        published.expect("sent").await.expect("stored");
    }

    let logged = angzarr_embedded::testing::Logged::new();
    let next = tokio::time::timeout(Duration::from_secs(20), feed.next());
    let (_, delivery) = logged
        .during(next)
        .await
        .expect("delivered in time")
        .expect("delivered");
    assert_eq!(delivery.sequence, 1, "the readable message, after it");
    let terminated = logged.of(angzarr_bus_nats::TERMINATED);
    assert_eq!(terminated.len(), 1, "{terminated:?}");
    assert_eq!(terminated[0].level.to_string(), "WARN");
    assert_eq!(terminated[0].field("subject"), Some(SUBJECT));
    assert_eq!(
        terminated[0].field("stream"),
        Some(settings.stream.as_str())
    );
}
