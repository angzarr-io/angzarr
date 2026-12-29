//! The broker that carries the application's events, connected to for as long as the
//! program runs: a coordinator starts without it, and accepts commands without it.

use std::convert::Infallible;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use angzarr_bus::Scope;
use angzarr_bus::event_hub::{AnyFeed, Feeds};
use angzarr_bus_nats::{ConnectionWatch, NatsTransport};
use angzarr_bus_rabbitmq::{Connections, RabbitError, RabbitTransport};
use angzarr_embedded::angzarr_ports::metrics::Metrics;
use angzarr_embedded::v1::{Cover, EventPage};
use angzarr_embedded::{BoxFuture, PublishFailure, Publishes, Time};
use async_nats::connection::State;
use async_nats::jetstream::{self, ErrorCode, context::GetStreamErrorKind};
use async_nats::{ClientError, ConnectErrorKind};
use coded_diagnostic::{Diagnostic as _, Report};
use lapin::protocol::{AMQPErrorKind, AMQPSoftError};
use lapin::uri::AMQPUri;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::error::{AppError, Told};
use crate::secret::{Login, Nats, Secret};
use crate::settings::{Broker, Bus, name::EVENT_BUS_URL};
use crate::store::RETRY;

/// How long the broker may take to be connected to.
const WITHIN: Duration = Duration::from_secs(10);

/// How often a connection to RabbitMQ is looked at.
const LOOKED_AT: Duration = Duration::from_millis(500);

/// How often the place that is left for a handler's messages is looked at.
const WINDOW_LOOKED_AT: Duration = Duration::from_secs(30);

/// `messaging.system.name`, as OpenTelemetry names RabbitMQ.
const RABBITMQ: &str = "rabbitmq";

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
    /// What became of the connection since the start; none once it is measured.
    changes: Option<Changes>,
    /// What measures them.
    measures: Option<JoinHandle<()>>,
    time: Arc<dyn Time>,
}

/// What becomes of the connection to the broker, in the order it does.
enum Changes {
    OfNats(mpsc::UnboundedReceiver<async_nats::Event>),
    /// Whether it stands, at each change.
    OfRabbit(mpsc::UnboundedReceiver<bool>),
}

/// `bus` joined: connected to from here on, whether it is there yet or not.
pub async fn joined(bus: &Bus, time: Arc<dyn Time>) -> Result<Joined, Report> {
    match &bus.at {
        Broker::Nats(at) => joined_nats(&at.0, &bus.name, time).await,
        Broker::RabbitMq(at) => Ok(joined_rabbit(at.clone(), &bus.name, time)),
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

    /// Measures from here on whether the connection stands, and how often it was lost since
    /// the start.
    pub fn measured(&mut self, metrics: Arc<dyn Metrics>) {
        let time = Arc::clone(&self.time);
        let changes = self.changes.take();
        self.measures = changes.map(|changes| tokio::spawn(changes.measured(metrics, time)));
    }

    /// What was answered last is sent, if that takes no longer than `within`, and the
    /// connection is let go.
    pub async fn left(self, within: Duration) {
        self.keeper.abort();
        for watch in [&self.watch, &self.measures].into_iter().flatten() {
            watch.abort();
        }
        let Some((client, _)) = self.nats else { return };
        if client.connection_state() != State::Connected {
            return;
        }
        tokio::select! {
            flushed = client.flush() => drop(flushed),
            () = self.time.sleep(within) => {}
        }
    }
}

impl Changes {
    /// Each told to `metrics`, until the connection is let go.
    async fn measured(self, metrics: Arc<dyn Metrics>, time: Arc<dyn Time>) {
        match self {
            Changes::OfNats(mut events) => {
                let watch = ConnectionWatch::new(metrics, time);
                while let Some(event) = events.recv().await {
                    watch.told(&event);
                }
            }
            Changes::OfRabbit(mut stands) => {
                metrics.bus_connected(RABBITMQ, false);
                while let Some(stands) = stands.recv().await {
                    metrics.bus_connected(RABBITMQ, stands);
                    if !stands {
                        metrics.bus_disconnected(RABBITMQ, lost().code());
                    }
                }
            }
        }
    }
}

/// That the connection to RabbitMQ was lost, as its adapter names it.
fn lost() -> RabbitError {
    RabbitError::Lost {
        queue: String::new(),
        ext_err_txt: String::new(),
    }
}

/// What failed, told in the log.
fn told(why: &str) {
    tracing::warn!(why, "the event bus is tried again");
}

/// The broker lets nobody in with what its address says: told each time, as nothing but
/// another address, or another password there, mends it.
fn login_refused() {
    tracing::error!(
        "the event bus refuses the user or the password in {EVENT_BUS_URL}: no event leaves, \
         and none is brought, until they are right"
    );
}

/// What the client of NATS says of itself, of which a refused login is told.
async fn heard(event: async_nats::Event) {
    let refused = [
        ConnectErrorKind::AuthorizationViolation,
        ConnectErrorKind::Authentication,
    ];
    if let async_nats::Event::ClientError(ClientError::Other(why)) = event
        && refused.iter().any(|kind| kind.to_string() == why)
    {
        login_refused();
    }
}

async fn joined_nats(at: &Nats, name: &str, time: Arc<dyn Time>) -> Result<Joined, Report> {
    let (told, events) = mpsc::unbounded_channel();
    let options = async_nats::ConnectOptions::new()
        .name("angzarr-coordinator")
        .event_callback(move |event| {
            // Closed where the program ends already.
            let _ = told.send(event.clone());
            heard(event)
        })
        .retry_on_initial_connect();
    let options = match at.login.clone() {
        Some(Login::User { name, password }) => options.user_and_password(name, password),
        Some(Login::Token(token)) => options.token(token),
        None => options,
    };
    let client = options.connect(&at.servers[..]).await;
    let client = client.map_err(|error| Report::of(&AppError::bus(&error)))?;
    let settings = angzarr_bus_nats::Settings {
        stream: name.to_ascii_uppercase(),
        prefix: name.to_string(),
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
        changes: Some(Changes::OfNats(events)),
        measures: None,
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

fn joined_rabbit(at: Secret<AMQPUri>, name: &str, time: Arc<dyn Time>) -> Joined {
    let (told, stands) = mpsc::unbounded_channel();
    let rabbit = Arc::new(Rabbit {
        at,
        settings: angzarr_bus_rabbitmq::Settings {
            exchange: name.to_string(),
            ..angzarr_bus_rabbitmq::Settings::default()
        },
        time: Arc::clone(&time),
        transport: OnceLock::new(),
        stands: told,
    });
    let keeper = Arc::clone(&rabbit);
    Joined {
        publishes: Arc::clone(&rabbit) as Arc<dyn Publishes + Send + Sync>,
        feeds: rabbit,
        keeper: tokio::spawn(async move { match keeper.kept().await {} }),
        nats: None,
        watch: None,
        changes: Some(Changes::OfRabbit(stands)),
        measures: None,
        time,
    }
}

/// RabbitMQ, whose client leaves it to the program to connect anew. Until the first
/// connection it takes nothing and brings nothing, and is asked again.
struct Rabbit {
    at: Secret<AMQPUri>,
    settings: angzarr_bus_rabbitmq::Settings,
    time: Arc<dyn Time>,
    transport: OnceLock<RabbitTransport>,
    /// Told whenever the connection is there, and whenever it is lost.
    stands: mpsc::UnboundedSender<bool>,
}

impl Rabbit {
    /// Connected, and again whenever the connection is lost.
    async fn kept(&self) -> Infallible {
        let mut failed = 0;
        let mut away = Away::default();
        loop {
            match self.connected().await {
                Ok(connections) => {
                    failed = 0;
                    away = Away::default();
                    // Closed where the program ends already.
                    let _ = self.stands.send(true);
                    self.while_connected(&connections).await;
                    let _ = self.stands.send(false);
                    away.told("the connection is lost", self.time.steady());
                }
                Err(why) => away.told(&why, self.time.steady()),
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
            connected = self.connect() => connected.map_err(|error| {
                if is_refused_login(&error) {
                    login_refused();
                }
                error.to_string()
            })?,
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
            lapin::Connection::connect_uri(self.at.0.clone(), properties).await
        };
        Ok(Connections {
            publishes: Arc::new(one().await?),
            consumes: Arc::new(one().await?),
        })
    }
}

/// How long the tries are quick before a person is told, as of NATS
/// ([`ConnectionWatch`]): a server that is started again is back by then.
const QUICK: Duration = Duration::from_secs(5);

/// The target of the alert that RabbitMQ stays away, its own as NATS's is
/// ([`angzarr_bus_nats::CONNECTION`]), so that an alarm can take that one alone.
const CONNECTION: &str = "angzarr_coordinator::connection";

/// Since when RabbitMQ is away, by [`Time::steady`]; none while it is there.
#[derive(Default)]
struct Away(Option<Duration>);

impl Away {
    /// Whether it is for longer, `now`, than the quick tries take.
    fn stays(&mut self, now: Duration) -> bool {
        now.saturating_sub(*self.0.get_or_insert(now)) >= QUICK
    }

    /// That a try failed `now`, and `why`: an alert once it stays away, whether an event
    /// waits for it or not.
    // @spec BUS-AWAY-001
    fn told(&mut self, why: &str, now: Duration) {
        match self.stays(now) {
            true => {
                tracing::error!(target: CONNECTION, why, "the event bus is away, and tried again");
            }
            false => told(why),
        }
    }
}

/// Whether RabbitMQ knows no such user, or not with this password.
fn is_refused_login(error: &lapin::Error) -> bool {
    matches!(error.kind(), lapin::ErrorKind::ProtocolError(error)
        if *error.kind() == AMQPErrorKind::Soft(AMQPSoftError::ACCESSREFUSED))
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
