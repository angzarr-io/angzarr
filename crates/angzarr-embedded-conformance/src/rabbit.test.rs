//! RabbitMQ as a scenario's event bus: one server, which `just test-rabbitmq` starts,
//! with an exchange for each scenario. Each process has connections of its own, which
//! its host makes, and makes again once they are lost.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use angzarr_bus_rabbitmq::lapin::options::BasicGetOptions;
use angzarr_bus_rabbitmq::lapin::types::AMQPValue;
use angzarr_bus_rabbitmq::lapin::{Connection, ConnectionProperties};
use angzarr_bus_rabbitmq::{Connections, RabbitTransport, Settings};
use angzarr_embedded::angzarr_bus::{format, Scope, Time};
use angzarr_embedded::v1::EventPage;
use angzarr_embedded::SignedDuration;
use angzarr_embedded_host::TokioTime;
use prost::Message as _;

use crate::tests::buses::{Message, MOST};
use crate::tests::world::Coordinator;

/// Another handler's queue: what the broker was sent.
const WITNESS: &str = "witness";

/// The scenario's exchange, and its own process there.
pub(crate) struct Rabbit {
    settings: Settings,
    pub(crate) this: Arc<RabbitTransport>,
}

async fn connection() -> Arc<Connection> {
    let port = std::env::var("ANGZARR_TEST_RABBITMQ_PORT");
    let port = port.expect("`just test-rabbitmq` starts the server and says its port");
    let uri = format!("amqp://127.0.0.1:{port}");
    let connected = Connection::connect(&uri, ConnectionProperties::default()).await;
    Arc::new(connected.expect("connected"))
}

async fn connections() -> Connections {
    Connections {
        publishes: connection().await,
        consumes: connection().await,
    }
}

impl Rabbit {
    /// The process of `w` joined to an exchange of the scenario's own.
    pub(crate) fn joined_by(w: &mut Coordinator) -> Rabbit {
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let count = COUNT.fetch_add(1, Ordering::SeqCst);
        let settings = Settings {
            exchange: format!("tier-{}-{count}", std::process::id()),
            // Of the server's time, which no test moves.
            again_after: SignedDuration::from_millis(200),
            // As NATS's own default.
            max_message: MOST,
            ..Settings::default()
        };
        let this = Rabbit::process(w, &settings);
        let made = this.ensure_exchange();
        w.hosted().block_outside(made).expect("the exchange");
        Rabbit { settings, this }
    }

    fn process(w: &mut Coordinator, settings: &Settings) -> Arc<RabbitTransport> {
        let connections = w.hosted().block_outside(connections());
        let time: Arc<dyn Time> = Arc::new(TokioTime::new());
        Arc::new(RabbitTransport::new(connections, settings.clone(), time))
    }

    /// The event bus, as the process of `world` has it.
    pub(crate) fn events_for(&self, world: &mut Coordinator) -> Arc<RabbitTransport> {
        Rabbit::process(world, &self.settings)
    }

    /// What the events of `aggregate` are kept for from now on, handled or not.
    pub(crate) fn witnesses(&self, w: &mut Coordinator, aggregate: &str) {
        let scope = Scope::aggregate(aggregate);
        let made = self.this.ensure_queue(WITNESS, &scope);
        w.hosted().block_outside(made).expect("the queue");
    }

    /// The process of `w` loses the server.
    pub(crate) fn goes(&self, w: &mut Coordinator) {
        w.hosted().block_outside(async {
            let lost = connections().await;
            for connection in [&lost.publishes, &lost.consumes] {
                let closed = connection.close(200, "away".into()).await;
                closed.expect("closed");
            }
            self.this.reconnected(lost);
        });
    }

    /// The server is there again, and the process of `w` connected to it.
    pub(crate) fn comes_back(&self, w: &mut Coordinator) {
        let connections = w.hosted().block_outside(connections());
        self.this.reconnected(connections);
    }

    /// Every message that the witness was brought, in the order that the server took them.
    pub(crate) fn sent(&self, w: &mut Coordinator) -> Vec<EventPage> {
        let messages = self.messages(w).into_iter();
        messages.map(|(page, _)| page).collect()
    }

    /// The same, each with the format that its header names.
    pub(crate) fn messages(&self, w: &mut Coordinator) -> Vec<Message> {
        self.kept(w, WITNESS)
    }

    /// Every dead letter that the server itself keeps for the handler `name`.
    pub(crate) fn dead_letters(&self, w: &mut Coordinator, name: &str) -> Vec<EventPage> {
        let kept = self.kept(w, &format!("{name}.dead-letters"));
        kept.into_iter().map(|(page, _)| page).collect()
    }

    /// Every message of the exchange's `queue`, taken from it.
    fn kept(&self, w: &mut Coordinator, queue: &str) -> Vec<Message> {
        let queue = format!("{}.{queue}", self.settings.exchange);
        w.hosted().block_outside(async {
            let connection = connection().await;
            let channel = connection.create_channel().await.expect("a channel");
            let mut sent = Vec::new();
            let options = BasicGetOptions { no_ack: true };
            while let Some(got) = (channel.basic_get(queue.as_str().into(), options).await)
                .expect("the queue is there")
            {
                let page = EventPage::decode(got.delivery.data.as_slice());
                let headers = got.delivery.properties.headers().as_ref();
                let format = headers.and_then(|headers| headers.inner().get(format::HEADER));
                let format = format.and_then(AMQPValue::as_long_string);
                sent.push((page.expect("a page"), format.map(ToString::to_string)));
            }
            sent
        })
    }
}
