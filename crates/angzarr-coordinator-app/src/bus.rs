//! The broker that carries the application's events, connected to for as long as the
//! program runs: a coordinator starts without it, and accepts commands without it.

use std::convert::Infallible;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use angzarr_bus::Scope;
use angzarr_bus::event_hub::{AnyFeed, Feeds};
use angzarr_bus_nats::NatsTransport;
use angzarr_bus_rabbitmq::{Connections, RabbitTransport};
use angzarr_embedded::v1::{Cover, EventPage};
use angzarr_embedded::{BoxFuture, PublishFailure, Publishes, Time};
use async_nats::connection::State;
use async_nats::jetstream::{self, ErrorCode, context::GetStreamErrorKind};
use coded_diagnostic::Report;
use tokio::task::JoinHandle;

use crate::error::{AppError, Told};
use crate::settings::{Bus, BusKind, Secret};
use crate::store::RETRY;

/// How long the broker may take to be connected to, or to take what is still to be
/// sent at the end.
const WITHIN: Duration = Duration::from_secs(10);

/// How often a connection to RabbitMQ is looked at.
const LOOKED_AT: Duration = Duration::from_millis(500);

/// How often the place that is left for a handler's messages is looked at.
const WINDOW_LOOKED_AT: Duration = Duration::from_secs(30);

/// The broker as an application is given it: where its events go, and what brings
/// those of others.
pub struct Joined {
    pub publishes: Arc<dyn Publishes + Send + Sync>,
    pub feeds: Arc<dyn Feeds>,
    /// What keeps the connection, or makes the stream.
    keeper: JoinHandle<()>,
    nats: Option<(async_nats::Client, NatsTransport)>,
    /// What looks at the place left for a handler's messages.
    watch: Option<JoinHandle<()>>,
    time: Arc<dyn Time>,
}

/// `bus` joined: connected to from here on, whether it is there yet or not.
pub async fn joined(bus: &Bus, time: Arc<dyn Time>) -> Result<Joined, Report> {
    match bus.kind {
        BusKind::Nats => joined_nats(bus, time).await,
        BusKind::RabbitMq => Ok(joined_rabbit(bus, time)),
    }
}

impl Joined {
    /// Alerts from here on whenever half of the place that NATS keeps for `handler`'s
    /// unanswered messages is taken ([`angzarr_bus_nats::Settings::window`]): full, it
    /// is brought nothing more, of any stream. RabbitMQ has no such place.
    pub fn watch(&mut self, handler: String) {
        let Some((client, transport)) = self.nats.clone() else {
            return;
        };
        let looking = looked_at(client, transport, handler, Arc::clone(&self.time));
        self.watch = Some(tokio::spawn(looking));
    }

    /// What was answered last is sent, and the connection is let go.
    pub async fn left(self) {
        self.keeper.abort();
        if let Some(watch) = &self.watch {
            watch.abort();
        }
        let Some((client, _)) = self.nats else { return };
        if client.connection_state() != State::Connected {
            return;
        }
        tokio::select! {
            flushed = client.flush() => drop(flushed),
            () = self.time.sleep(WITHIN) => {}
        }
    }
}

/// What failed, told in the log.
fn told(why: &str) {
    tracing::warn!(why, "the event bus is tried again");
}

async fn joined_nats(bus: &Bus, time: Arc<dyn Time>) -> Result<Joined, Report> {
    let options = async_nats::ConnectOptions::new()
        .name("angzarr-coordinator")
        .retry_on_initial_connect();
    let servers: Vec<&str> = bus.at.0.split(',').collect();
    let client = options.connect(&servers[..]).await;
    let client = client.map_err(|error| Report::of(&AppError::bus(&error)))?;
    let settings = angzarr_bus_nats::Settings {
        stream: bus.name.to_ascii_uppercase(),
        prefix: bus.name.clone(),
        ..angzarr_bus_nats::Settings::default()
    };
    let transport = NatsTransport::new(client.clone(), settings);
    let making = made(client.clone(), transport.clone(), Arc::clone(&time));
    Ok(Joined {
        publishes: Arc::new(transport.clone()),
        feeds: Arc::new(transport.clone()),
        keeper: tokio::spawn(making),
        nats: Some((client, transport)),
        watch: None,
        time,
    })
}

/// The stream of `transport`, made if the server has none. One that is there stays as
/// it is: its replicas and its limits are the operator's.
async fn made(client: async_nats::Client, transport: NatsTransport, time: Arc<dyn Time>) {
    let context = jetstream::new(client);
    let mut failed = 0;
    while let Err(why) = there(&context, &transport).await {
        told(&why);
        time.backoff(&RETRY, failed).await;
        failed = failed.saturating_add(1);
    }
}

async fn there(context: &jetstream::Context, transport: &NatsTransport) -> Result<(), String> {
    let found = context.get_stream(&transport.settings().stream).await;
    let Err(error) = found else { return Ok(()) };
    let missing = matches!(error.kind(), GetStreamErrorKind::JetStream(error)
        if error.error_code() == ErrorCode::STREAM_NOT_FOUND);
    if !missing {
        return Err(error.to_string());
    }
    let made = transport.ensure_stream().await;
    made.map_err(|error| Told(&Report::of(&error)).to_string())
}

async fn looked_at(
    client: async_nats::Client,
    transport: NatsTransport,
    handler: String,
    time: Arc<dyn Time>,
) {
    let context = jetstream::new(client);
    let (stream, window) = (&transport.settings().stream, transport.settings().window);
    loop {
        time.sleep(WINDOW_LOOKED_AT).await;
        // A server that does not answer is told of where its messages are asked for.
        let Ok(stream) = context.get_stream(stream).await else {
            continue;
        };
        let Ok(consumer) = stream.consumer_info(&handler).await else {
            continue;
        };
        let unanswered = consumer.num_ack_pending;
        if half_taken(unanswered, window) {
            tracing::error!(
                handler,
                unanswered,
                window,
                "half of its unanswered messages' place is taken: full, nothing more is brought"
            );
        }
    }
}

fn half_taken(unanswered: usize, window: usize) -> bool {
    unanswered >= window.div_ceil(2)
}

fn joined_rabbit(bus: &Bus, time: Arc<dyn Time>) -> Joined {
    let rabbit = Arc::new(Rabbit {
        at: bus.at.clone(),
        settings: angzarr_bus_rabbitmq::Settings {
            exchange: bus.name.clone(),
            ..angzarr_bus_rabbitmq::Settings::default()
        },
        time: Arc::clone(&time),
        transport: OnceLock::new(),
    });
    let keeper = Arc::clone(&rabbit);
    Joined {
        publishes: Arc::clone(&rabbit) as Arc<dyn Publishes + Send + Sync>,
        feeds: rabbit,
        keeper: tokio::spawn(async move { match keeper.kept().await {} }),
        nats: None,
        watch: None,
        time,
    }
}

/// RabbitMQ, whose client leaves it to the program to connect anew. Until the first
/// connection it takes nothing and brings nothing, and is asked again.
struct Rabbit {
    at: Secret,
    settings: angzarr_bus_rabbitmq::Settings,
    time: Arc<dyn Time>,
    transport: OnceLock<RabbitTransport>,
}

impl Rabbit {
    /// Connected, and again whenever the connection is lost.
    async fn kept(&self) -> Infallible {
        let mut failed = 0;
        loop {
            match self.connected().await {
                Ok(connections) => {
                    failed = 0;
                    self.while_connected(&connections).await;
                    told("the connection is lost");
                }
                Err(why) => told(&why),
            }
            self.time.backoff(&RETRY, failed).await;
            failed = failed.saturating_add(1);
        }
    }

    async fn while_connected(&self, connections: &Connections) {
        let both = [&connections.publishes, &connections.consumes];
        while both.iter().all(|one| one.status().connected()) {
            self.time.sleep(LOOKED_AT).await;
        }
    }

    /// Two new connections, given to the transport, the exchange there.
    async fn connected(&self) -> Result<Connections, String> {
        let connections = tokio::select! {
            connected = self.connect() => connected.map_err(|error| error.to_string())?,
            () = self.time.sleep(WITHIN) => return Err("not connected in time".to_string()),
        };
        let transport = self.transport.get_or_init(|| {
            let (settings, time) = (self.settings.clone(), Arc::clone(&self.time));
            RabbitTransport::new(connections.clone(), settings, time)
        });
        transport.reconnected(connections.clone());
        let made = transport.ensure_exchange().await;
        made.map_err(|error| Told(&Report::of(&error)).to_string())?;
        Ok(connections)
    }

    async fn connect(&self) -> lapin::Result<Connections> {
        let one = async || {
            let properties = lapin::ConnectionProperties::default();
            lapin::Connection::connect(&self.at.0, properties).await
        };
        Ok(Connections {
            publishes: Arc::new(one().await?),
            consumes: Arc::new(one().await?),
        })
    }
}

impl Publishes for Rabbit {
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        match self.transport.get() {
            Some(transport) => transport.publish_committed(stream, pages),
            None => Box::pin(async {
                Err(Box::new(AppError::BusNotConnected) as Box<dyn PublishFailure>)
            }),
        }
    }
}

impl Feeds for Rabbit {
    fn is_a_broker(&self) -> bool {
        true
    }

    fn open<'a>(
        &'a self,
        component: &'a str,
        scope: &'a Scope,
        time: Arc<dyn Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, Report>> {
        match self.transport.get() {
            Some(transport) => transport.open(component, scope, time),
            None => Box::pin(async { Err(Report::of(&AppError::BusNotConnected)) }),
        }
    }
}

#[cfg(test)]
#[path = "bus.test.rs"]
mod tests;
