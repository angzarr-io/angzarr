//! The bus contract, over a real RabbitMQ: what the driver of every broker is held to
//! (`angzarr_bus::contract`).

use std::sync::Arc;

use angzarr_bus::contract::{Broker, AGGREGATE};
use angzarr_bus::event_hub::Prefetch;
use angzarr_bus::{Publish as _, Scope, Time};
use angzarr_bus_rabbitmq::lapin::options::BasicPublishOptions;
use angzarr_bus_rabbitmq::lapin::types::{AMQPValue, FieldTable};
use angzarr_bus_rabbitmq::lapin::BasicProperties;
use angzarr_bus_rabbitmq::{RabbitFeed, RabbitTransport, Settings};
use angzarr_proto::time::SignedDuration;
use angzarr_proto::v1::{Cover, EventPage};

use crate::server::{port, time, Server};

const CONSUMER: &str = "projector-ledger-noted";

struct Rabbit {
    server: Server,
    transport: RabbitTransport,
}

impl Rabbit {
    async fn started() -> Rabbit {
        let server = Server::fresh();
        let transport = server.transport(server.settings()).await;
        Rabbit { server, transport }
    }
}

impl Broker for Rabbit {
    type Feed = RabbitFeed;

    /// Before anything is published, as a deployment makes it: RabbitMQ keeps an event for
    /// the queues that exist.
    async fn made(&mut self, longest: SignedDuration) {
        self.server.again_after = longest;
        let transport = self.server.transport(self.server.settings()).await;
        let scope = Scope::aggregate(AGGREGATE);
        let made = transport.ensure_queue(CONSUMER, &scope).await;
        made.expect("the handler's queue");
    }

    async fn copy(&self, scope: &Scope, prefetch: Prefetch) -> RabbitFeed {
        let settings = Settings {
            prefetch,
            ..self.server.settings()
        };
        let transport = self.server.transport(settings).await;
        transport.feed(CONSUMER, scope).await.expect("opened")
    }

    async fn publish(&self, stream: &Cover, event: &EventPage) {
        let pages = std::slice::from_ref(event);
        let sent = self.transport.publish(stream, pages).await;
        sent.expect("published");
    }

    async fn publish_damaged(&self, stream: &Cover, sequence: u64) {
        let root = &stream.root.as_ref().expect("a root").value;
        let root: String = root.iter().map(|byte| format!("{byte:02x}")).collect();
        let mut headers = FieldTable::default();
        for (name, value) in [
            ("angzarr-aggregate", stream.aggregate.clone()),
            ("angzarr-root", root),
            ("angzarr-sequence", sequence.to_string()),
        ] {
            headers.insert(name.into(), AMQPValue::LongString(value.into()));
        }
        let connection = self.server.connection_by(port()).await;
        let channel = connection.create_channel().await.expect("a channel");
        let confirms = channel.confirm_select(Default::default()).await;
        confirms.expect("confirms");
        let sent = channel.basic_publish(
            self.server.exchange.as_str().into(),
            stream.aggregate.as_str().into(),
            BasicPublishOptions::default(),
            &[0xff, 0xff],
            BasicProperties::default().with_headers(headers),
        );
        let stored = sent.await.expect("sent").await.expect("answered");
        assert!(stored.is_ack());
    }

    fn time(&self) -> Arc<dyn Time> {
        time()
    }
}

mod feed {
    use super::*;

    angzarr_bus::bus_contract!(feed, #[tokio::test], Rabbit::started().await);
}

mod hub {
    use super::*;

    angzarr_bus::bus_contract!(hub, #[tokio::test], Rabbit::started().await);
}
