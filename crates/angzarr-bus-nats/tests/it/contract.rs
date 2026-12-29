//! The bus contract, over a real nats-server: what the driver of every broker is held
//! to (`angzarr_bus::contract`).

use std::sync::Arc;

use angzarr_bus::contract::Broker;
use angzarr_bus::event_hub::Prefetch;
use angzarr_bus::{Publish as _, Scope, Time};
use angzarr_bus_nats::{DurableFeed, NatsTransport, Settings};
use angzarr_proto::time::SignedDuration;
use angzarr_proto::v1::{Cover, EventPage};
use async_nats::jetstream::message::PublishMessage;
use prost::Message as _;

use crate::world::{time, World, CONSUMER};

/// The server, with the default settings but for its wait for an answer, which the
/// checks wait out. Every copy is over one client, which goes on when a copy ends.
struct Nats(World);

impl Nats {
    async fn started() -> Nats {
        let settings = Settings {
            ack_wait: SignedDuration::from_secs(1),
            ..Settings::default()
        };
        Nats(World::new(settings).await)
    }

    /// `body` as the message of the event at `sequence` of `stream`, `format` in its header.
    async fn put(&self, stream: &Cover, sequence: u64, body: Vec<u8>, format: Option<&str>) {
        let root = &stream.root.as_ref().expect("a root").value;
        let root: String = root.iter().map(|byte| format!("{byte:02x}")).collect();
        let subject = format!("angzarr.~{}._.~{root}", stream.aggregate);
        let mut message = PublishMessage::build()
            .payload(body.into())
            .message_id(format!("{subject}:{sequence}"));
        if let Some(format) = format {
            message = message.header("angzarr-format", format);
        }
        let sent = self.0.operator().send_publish(subject, message).await;
        sent.expect("sent").await.expect("stored");
    }
}

impl Broker for Nats {
    type Feed = DurableFeed;

    /// The first copy makes it, of all that is there: each message has a delay of its own.
    async fn made(&mut self, _: SignedDuration) {}

    async fn copy(&self, scope: &Scope, prefetch: Prefetch) -> DurableFeed {
        let settings = Settings {
            prefetch,
            ..self.0.transport.settings().clone()
        };
        let transport = NatsTransport::new(self.0.client.clone(), settings);
        let feed = transport.feed(CONSUMER, scope, time()).await;
        feed.map_err(|error| error.to_string()).expect("opened")
    }

    async fn publish(&self, stream: &Cover, event: &EventPage) {
        let pages = std::slice::from_ref(event);
        let sent = self.0.transport.publish(stream, pages).await;
        sent.expect("published");
    }

    async fn publish_damaged(&self, stream: &Cover, sequence: u64) {
        self.put(stream, sequence, vec![0xff, 0xff], None).await;
    }

    async fn publish_named(&self, stream: &Cover, event: &EventPage, name: Option<&str>) {
        let body = event.encode_to_vec();
        self.put(stream, event.plain_sequence(), body, name).await;
    }

    fn time(&self) -> Arc<dyn Time> {
        time()
    }
}

mod feed {
    use super::*;

    angzarr_bus::bus_contract!(feed, #[tokio::test], Nats::started().await);
}

mod hub {
    use super::*;

    angzarr_bus::bus_contract!(hub, #[tokio::test], Nats::started().await);
}
