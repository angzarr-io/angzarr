//! angzarr's event bus over RabbitMQ, 4.3 or later: the publish side
//! ([`Publish`]), and the feed that tells an event handler's hub of another process's events
//! ([`RabbitFeed`], opened by [`RabbitTransport::feed`]).
//!
//! Native only: an application wires it in; `angzarr-embedded`'s core does not depend on
//! it. The host connects to the server, and again when a connection is lost
//! ([`Connections`]); it runs what is to be run and gives the time.
//!
//! # On the server
//!
//! - One durable direct exchange ([`Settings::exchange`]). An event is published to it under
//!   its aggregate's name, so that name has at most 255 bytes.
//! - One [quorum queue](https://www.rabbitmq.com/docs/quorum-queues) for each handler,
//!   `<exchange>.<consumer>`, bound to the aggregates that it reads and shared by its copies.
//! - Its dead letter queue, `<exchange>.<consumer>.dead-letters`.
//!
//! A message is the event page's protobuf (`io.angzarr.v1.EventPage`). Other programs may read
//! it, so its headers, each a text, stay as they are:
//!
//! | Header | Says | There |
//! |---|---|---|
//! | `angzarr-aggregate`, `angzarr-root` (hex), `angzarr-sequence` | which event it is, so that a copy whose body is damaged still says so | always |
//! | `angzarr-format` ([`format::HEADER`](angzarr_bus::format::HEADER)) | the format of the event's business content, as the page's `serialization` names it: `protobuf` or another name ([`angzarr_bus::format`]) | always; a message without it is protobuf |
//! | `traceparent`, `tracestate` (W3C Trace Context) | the trace ([`angzarr_ports::trace`]), at each delivery and in the dead letter queue too | where whoever recorded the event stands in one |
//!
//! A message whose `angzarr-format` says something else than its page cannot be read. An event
//! that is announced names the format that its content has in the store. A deleted stream's last
//! event is angzarr's own message, so it is `protobuf`.
//!
//! One that cannot be read is asked for again, and logged at warn under
//! [`UNREADABLE`]; it is done once its event is handled. One that names no event of
//! angzarr's comes again until an operator removes it.
//!
//! # An event that is too large
//!
//! An event above [`Settings::max_message`] is announced: its message has the page's
//! sequence, the name of its content's format and nothing else, and its feed tells of it without a page. Its handler reads it
//! from its source, as any event that is missing, so it waits where the source is away.
//!
//! # Order, with several copies
//!
//! | | What it gives | What it costs |
//! |---|---|---|
//! | **One queue, all copies on it** (chosen) | Any number of copies, which share all work; one that dies is replaced at once | The server [keeps no order](https://www.rabbitmq.com/docs/queues#message-ordering) between consumers, nor for what is given back |
//! | A fixed number of queues behind a [hash exchange](https://www.rabbitmq.com/docs/modulus-hash-exchange), each with a [single active consumer](https://www.rabbitmq.com/docs/consumers#single-active-consumer) | The server gives a stream to one copy at a time | The number of queues bounds the copies, and changing it moves the streams while old events still wait. Nothing spreads the active consumers over the copies. A message that is given back still loses its place |
//! | A [stream](https://www.rabbitmq.com/docs/streams), partitioned | The order never changes, and history can be read again | It is read by offset and not answered message by message, so one failed event would hold its whole partition, or angzarr would keep a list of its own |
//!
//! The first is enough because the order is not the server's to keep. The hub compares each
//! event with the handler's saved position and reads what is missing from the event store,
//! and a position is saved only where it still stands as it was read (ruling 607). The
//! others would add parts and still need all of that, for a message that comes again. The
//! cost is that two copies may work on one event at the same time, of which one drops its
//! work.
//!
//! # What RabbitMQ lacks, and what stands in for it
//!
//! - **A delay for each message that is given back.** Over AMQP 0.9.1, which the client
//!   speaks, it is [one for the whole
//!   queue](https://www.rabbitmq.com/docs/quorum-queues#delayed-retry), and this is set to
//!   the longest that the hub asks for ([`Settings::again_after`]). While it waits a message
//!   is with no copy. So the hub's tries keep their pauses: a stream that stopped is tried
//!   when its first message is back, once a pause by each copy that has one, and one that is
//!   held for something that is away the hub tries again itself, after its own shorter and rising pauses. What is
//!   lost: an operator who resumes a stream or mends a handler waits for up to the whole
//!   delay, and what the hub has handled meanwhile stands in the queue for as long. Servers
//!   before 4.3 have no such delay; [`RabbitTransport::ensure_queue`] finds out before it makes
//!   anything, and refuses them.
//! - **Word that a message is still worked on.** A consumer that holds one for 30 minutes
//!   loses it, by default. Each feed asks for 30 days.
//! - **Events from before a queue was there.** They are not kept for it. A handler is given
//!   them from the event store, with the next event of their stream, or at a backfill;
//!   [`RabbitTransport::ensure_queue`] makes the queue before the handler first runs.
//!
//! # What the operator sees
//!
//! - **A copy that ends** loses its messages to the others at once if its connection closes,
//!   and after the connection's [heartbeat](https://www.rabbitmq.com/docs/heartbeats) has
//!   failed if its machine is gone.
//! - **A queue keeps everything until it is handled**, however long its handler is away. The
//!   queue of a handler that is no more grows until it is removed.
//! - **The dead letter queue has what was brought too often to copies that then ended**
//!   without an answer: the server's
//!   [limit](https://www.rabbitmq.com/docs/quorum-queues#poison-message-handling), 20 unless
//!   a policy says otherwise. All that a crashing copy held counts, up to its prefetch, so
//!   events stand there that nothing is wrong with. They are moved back with the server's
//!   tools. A message is [there before it leaves the
//!   queue](https://www.rabbitmq.com/docs/quorum-queues#activating-at-least-once-dead-lettering).
//!   **An event that the handler fails on is not there**: it was answered, and goes on coming
//!   back. It is among angzarr's own dead letters, with the reason.
//! - **Waiting messages** (behind a failed event, or of a suspended stream) are counted in
//!   the queue's length, not among those given out. **Once due they come before those that
//!   are new.** So a queue has a limit: with more waiting than its copies can take and give
//!   back within one delay, nothing else is reached. One copy took 5,600 a second in a test
//!   build beside its server, which makes about 400,000 at the default delay. With 20,000
//!   waiting an event of another stream was handled within 4 seconds; at a delay of one
//!   second it was not in 90.
//!
//! # What the operator sets
//!
//! By [policy](https://www.rabbitmq.com/docs/policies), as `^angzarr\.`: `delivery-limit`,
//! and `expires` for queues that nobody reads. A length limit makes the server refuse
//! publishes ([`RabbitError::Full`]), and one full queue refuses them for the handlers
//! of the same aggregate too; what waits counts as well. `delayed-retry-min` makes the
//! delay shorter than the host's, never longer. A message's TTL would move events
//! that only wait to the dead letter queue.
//!
//! # An event that the server does not take
//!
//! What it says decides what the publisher does ([`PublishFault`](angzarr_bus::PublishFault)):
//!
//! | What the server says | The error | It is |
//! |---|---|---|
//! | the connection is gone, or cannot make a channel | [`RabbitError::Unreached`] | away |
//! | the channel closed by 404: there is no such exchange | [`RabbitError::Unreached`] | away |
//! | nothing within [`Settings::answer_within`] | [`RabbitError::Unanswered`] | away |
//! | [`basic.nack`](https://www.rabbitmq.com/docs/confirms#server-sent-nacks): a queue is at its length limit | [`RabbitError::Full`] | full |
//! | the channel closed, by a soft error: 311 or 406, too large; 403, not allowed | [`RabbitError::Publish`] | there, and refuses this event |
//! | a name that it takes none like | [`RabbitError::BadName`] | there, and refuses this event |
//!
//! **An exchange that was deleted** while the connection stands is not made again by a publish.
//! It is when the host calls [`RabbitTransport::ensure_exchange`], as angzarr's coordinator does
//! at each new connection, or when a feed is opened over it. Until then events wait in their store,
//! with an alert at each failed try. An operator makes it again (direct, durable), or has the
//! program connect anew.
//!
//! **Two applications in one virtual host** need an exchange each ([`Settings::exchange`]):
//! with the same one, two handlers of one name would share a queue, and each would be given
//! a part of its events.
//!
//! # In a release
//!
//! Opening a feed adds aggregates to the queue and never takes one away, so an old copy that
//! connects again does not keep events from a new one. An aggregate that a handler no longer
//! reads stays bound, and its messages come back again and again: once the last old copy is
//! gone, an operator removes the binding with the server's tools.
//!
//! The server keeps a queue's properties as they were when it was made. A release with
//! another [`Settings::again_after`] is refused its queue until an operator has removed that,
//! and what it had is read from the event store, as a gap.
//!
//! # Dependencies
//!
//! - `angzarr-ports`: the trace beside a message ([`angzarr_ports::trace`]).
//! - `lapin`, the RabbitMQ client (owner ruling), with no runtime and no TLS of its own:
//!   the host's connections have both. Its `amq-protocol` crates are BSD-2-Clause.
//! - `tokio` (`sync`): the locks held while a message or a channel is waited for. It starts
//!   no runtime.
//! - `futures-util`: the messages, which lapin yields as a `futures` stream, and the wait
//!   for the first of the server's word and its time.
//! - `prost`: the protobuf bytes of an event page.
//! - `tracing` (the workspace's): a message that cannot be read has no caller, so it is an
//!   event under [`UNREADABLE`], for whatever subscriber the application installs.

mod error;
mod feed;
mod message;
mod outlet;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{AnyFeed, Feeds, Prefetch};
use angzarr_bus::{Publish, Scope, Time};
use angzarr_ports::trace::{taken, TraceContext};
use angzarr_proto::time::{SignedDuration, TimeLimit};
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_proto::BoxFuture;
use coded_diagnostic::Report;
use lapin::options::{BasicConsumeOptions, ExchangeDeclareOptions, QueueDeclareOptions};
use lapin::protocol::{AMQPErrorKind, AMQPSoftError};
use lapin::types::{AMQPValue, FieldTable, ShortString};
use lapin::{Channel, Consumer, ErrorKind, ExchangeKind};
use prost::Message as _;
use tokio::sync::Mutex;

/// The client that the host connects with, at the version whose connections this crate
/// takes.
pub use lapin;

pub use error::RabbitError;
pub use feed::{RabbitFeed, Ticket};

use outlet::{Outlet, Unsent};

/// This crate's en-US messages, its name first: what an edge's catalog
/// embeds to render its diagnostics.
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// The `tracing` target of a message on a handler's queue that cannot be read.
pub const UNREADABLE: &str = "angzarr_bus_rabbitmq::unreadable";

/// How long a copy may hold a message without an answer before the server takes it back
/// and ends the feed ([consumer
/// timeout](https://www.rabbitmq.com/docs/quorum-queues#consumer-timeout)): 30 days. The
/// server's own default is 30 minutes, which an event may well wait for its turn; and it
/// cannot be told that a message is still worked on.
const HOLDS: SignedDuration = SignedDuration::from_hours(30 * 24);

/// The host's connections to the server.
///
/// **Two, for the server stops reading from one that publishes** while it is short of
/// memory or disk ([alarms](https://www.rabbitmq.com/docs/alarms)). Over one alone the
/// answers would then not reach it either, and what is handled would not be removed,
/// which is what frees the disk.
///
/// **The host makes them again.** The loss of the one ends every feed, and the loss of the
/// other fails every publish. The host then opens another, gives it to the transport
/// ([`RabbitTransport::reconnected`]) and opens its feeds again. The client's own recovery
/// (`ConnectionProperties::enable_auto_recover`) does not stand in for that: lapin 4.13.1
/// gives up for good, whatever its backoff says, once an attempt is accepted and then
/// closed, as a proxy does while the server starts.
#[derive(Clone)]
pub struct Connections {
    /// What events are published over.
    pub publishes: Arc<lapin::Connection>,
    /// What messages are brought and answered over.
    pub consumes: Arc<lapin::Connection>,
}

/// Where the adapter keeps events on the server, and how a component consumes them. The
/// limits of a queue (its length, its age, how often a message may be brought) are the
/// server's, by [policy](crate#what-the-operator-sets).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// The exchange that events are published to, and the first part of every queue's name.
    /// `angzarr` by default.
    pub exchange: String,
    /// How many of a handler's messages one copy holds unanswered at most ([`Prefetch`]),
    /// 256 by default; the server takes no more than 65,535. The client holds them all in
    /// memory.
    pub prefetch: Prefetch,
    /// The largest message that the server takes, in bytes: its own
    /// [`max_message_size`](https://www.rabbitmq.com/docs/limits), 16 MiB by default, which
    /// it tells no client. An event that is larger is announced
    /// ([an event that is too large](crate#an-event-that-is-too-large)). **Not above the
    /// server's own**: the server closes the channel at a message that is, which fails
    /// what others publish at that moment, and the event's stream is held at it until the
    /// setting is right.
    pub max_message: usize,
    /// How long the server may take to confirm a message. 30 seconds by default.
    pub answer_within: SignedDuration,
    /// How long a message waits that is asked for again, whatever the hub asked for: the
    /// longest that it asks, which is [`Parts::retry`]'s longest, its jitter included. 72
    /// seconds by default, as that has it. The queue is made with it, and one that is
    /// there with another is refused.
    ///
    /// Shorter, a message comes before its stream is due and is given back once more;
    /// longer, a stream that stopped is tried later.
    ///
    /// [`Parts::retry`]: angzarr_bus::event_hub::Parts::retry
    pub again_after: SignedDuration,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            exchange: "angzarr".to_string(),
            prefetch: Prefetch::default(),
            max_message: 16 * 1024 * 1024,
            answer_within: SignedDuration::from_secs(30),
            again_after: SignedDuration::from_secs(72),
        }
    }
}

/// The feeds and the publish side over one exchange. See the crate.
pub struct RabbitTransport {
    connections: Arc<Current>,
    settings: Settings,
    outlet: Outlet,
    /// The server is known to hold back what is given back.
    held_back: AtomicBool,
}

/// The connections as the host last gave them.
struct Current(std::sync::Mutex<Connections>);

impl Current {
    fn lock(&self) -> std::sync::MutexGuard<'_, Connections> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn publishes(&self) -> Arc<lapin::Connection> {
        Arc::clone(&self.lock().publishes)
    }

    fn consumes(&self) -> Arc<lapin::Connection> {
        Arc::clone(&self.lock().consumes)
    }
}

/// The feed of each handler ([`RabbitTransport::feed`]), its queue named as it is. The
/// waits are on the transport's own time. While the host has not given a new connection
/// for a lost one ([`RabbitTransport::reconnected`]) each try fails.
impl Feeds for RabbitTransport {
    fn is_a_broker(&self) -> bool {
        true
    }

    fn open<'a>(
        &'a self,
        component: &'a str,
        scope: &'a Scope,
        _: Arc<dyn Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, Report>> {
        Box::pin(async move {
            let opened = self.feed(component, scope).await;
            (opened.map(AnyFeed::new)).map_err(|error| Report::of(&error))
        })
    }
}

/// Its settings: the connections show nothing of use.
impl std::fmt::Debug for RabbitTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitTransport")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

/// Something of the server's could not be made.
fn unmade(name: &str) -> impl Fn(lapin::Error) -> RabbitError + '_ {
    move |error| RabbitError::Topology {
        name: name.to_string(),
        ext_err_txt: error.to_string(),
    }
}

/// `name` as the server is given it.
fn short(name: &str) -> Result<ShortString, RabbitError> {
    let taken = ShortString::try_new(name).ok();
    let taken = taken.filter(|_| !name.contains('\0'));
    taken.ok_or_else(|| RabbitError::BadName {
        name: name.to_string(),
    })
}

fn milliseconds(long: SignedDuration) -> AMQPValue {
    AMQPValue::LongLongInt(i64::try_from(long.as_millis()).unwrap_or(i64::MAX))
}

fn text(value: &str) -> AMQPValue {
    AMQPValue::LongString(value.into())
}

/// The properties of a queue, `quorum` among them.
fn quorum(others: &[(&str, AMQPValue)]) -> FieldTable {
    let mut properties = FieldTable::default();
    properties.insert("x-queue-type".into(), text("quorum"));
    for (name, value) in others {
        properties.insert((*name).into(), value.clone());
    }
    properties
}

impl RabbitTransport {
    /// Over the host's `connections`, as `settings` say. `time` is what it waits on.
    pub fn new(
        connections: Connections,
        settings: Settings,
        time: Arc<dyn Time>,
    ) -> RabbitTransport {
        let connections = Arc::new(Current(std::sync::Mutex::new(connections)));
        let within = Duration::from(TimeLimit::from(settings.answer_within));
        RabbitTransport {
            outlet: Outlet::of(Arc::clone(&connections), within, time),
            connections,
            settings,
            held_back: AtomicBool::default(),
        }
    }

    /// Over these `connections` from now on: the host's new ones, in place of any that is
    /// lost. A feed that is open keeps the one that brings its messages, and ends with it.
    pub fn reconnected(&self, connections: Connections) {
        *self.connections.lock() = connections;
    }

    /// The queue of `consumer`.
    fn queue(&self, consumer: &str) -> String {
        format!("{}.{consumer}", self.settings.exchange)
    }

    /// A channel to make `name` over.
    async fn channel(&self, name: &str) -> Result<Channel, RabbitError> {
        let made = self.connections.consumes().create_channel().await;
        made.map_err(unmade(name))
    }

    /// Make the exchange, if it is not there: what a program that publishes calls first.
    /// Without it every publish fails.
    ///
    /// # Errors
    ///
    /// [`RabbitError::Topology`]: the server refused, or one of that name has other
    /// properties.
    pub async fn ensure_exchange(&self) -> Result<(), RabbitError> {
        let name = &self.settings.exchange;
        let options = ExchangeDeclareOptions {
            durable: true,
            ..ExchangeDeclareOptions::default()
        };
        let (short, none) = (short(name)?, FieldTable::default());
        let channel = self.channel(name).await?;
        let made = channel.exchange_declare(short, ExchangeKind::Direct, options, none);
        made.await.map_err(unmade(name))
    }

    /// Make the queue of `consumer` for the events of `scope`, if it is not there, its dead
    /// letter queue beside it, and the exchange. **The server keeps an event for the queues
    /// that are there when it is published, and for no other**: what is to be kept for a
    /// handler that has not run yet needs its queue first, so a deployment may call this
    /// before it. [`RabbitTransport::feed`] does it too.
    ///
    /// A queue that is there takes the events of `scope` from now on, beside those that it
    /// has: an older copy that opens its feed during a release takes nothing from a newer
    /// one ([what it no longer reads](crate#in-a-release)).
    ///
    /// # Errors
    ///
    /// - [`RabbitError::NoDelay`]: the server is older than 4.3. It would bring a message
    ///   that is asked for again at once, and so without end. Nothing is made there.
    /// - [`RabbitError::BadName`]: the consumer's, or an aggregate's.
    /// - [`RabbitError::Topology`]: the server refused, or a queue of that name has other
    ///   properties, another [`Settings::again_after`] among them.
    pub async fn ensure_queue(&self, consumer: &str, scope: &Scope) -> Result<(), RabbitError> {
        self.holds_back().await?;
        self.ensure_exchange().await?;
        let queue = self.queue(consumer);
        let dead = dead_letters(&queue);
        let channel = self.channel(&queue).await?;
        let durable = QueueDeclareOptions::durable();
        let made = channel.queue_declare(short(&dead)?, durable, quorum(&[]));
        made.await.map_err(unmade(&dead))?;
        let made = channel.queue_declare(short(&queue)?, durable, self.kept(&queue));
        made.await.map_err(unmade(&queue))?;
        for aggregate in scope.aggregates() {
            let (exchange, none) = (short(&self.settings.exchange)?, FieldTable::default());
            let key = short(aggregate)?;
            let bound = channel.queue_bind(short(&queue)?, exchange, key, Default::default(), none);
            bound.await.map_err(unmade(&queue))?;
        }
        Ok(())
    }

    /// The properties of a handler's `queue`.
    fn kept(&self, queue: &str) -> FieldTable {
        let after = milliseconds(self.settings.again_after);
        quorum(&[
            ("x-dead-letter-exchange", text("")),
            ("x-dead-letter-routing-key", text(&dead_letters(queue))),
            // It is on the one before it is gone from the other, which asks for the
            // next.
            ("x-dead-letter-strategy", text("at-least-once")),
            ("x-overflow", text("reject-publish")),
            // What is given back waits, and not what a copy had that ended.
            ("x-delayed-retry-type", text("returned")),
            ("x-delayed-retry-min", after.clone()),
            // It would grow with each copy that ended with the message, if an operator's
            // policy has a higher one.
            ("x-delayed-retry-max", after),
        ])
    }

    /// Open the messages of `consumer`, of `scope`'s streams: what [`Hub::attach`] takes.
    /// The name is the component's alone: its copies all open the same queue, and the
    /// server splits its messages between them. Two names would each be brought every
    /// event. The queue is made if it is not there ([`RabbitTransport::ensure_queue`]).
    ///
    /// # Errors
    ///
    /// Those of [`RabbitTransport::ensure_queue`], and [`RabbitError::Consume`]: the server
    /// refused.
    ///
    /// [`Hub::attach`]: angzarr_bus::event_hub::Hub::attach
    pub async fn feed(&self, consumer: &str, scope: &Scope) -> Result<RabbitFeed, RabbitError> {
        self.ensure_queue(consumer, scope).await?;
        let queue = self.queue(consumer);
        let channel = self.channel(&queue).await?;
        let opened = self.consumed(&channel, short(&queue)?).await;
        let messages = opened.map_err(|error| RabbitError::Consume {
            queue: queue.clone(),
            ext_err_txt: error.to_string(),
        })?;
        Ok(RabbitFeed {
            queue,
            channel,
            messages: Mutex::new(messages),
        })
    }

    async fn consumed(&self, channel: &Channel, queue: ShortString) -> lapin::Result<Consumer> {
        let prefetch = u16::try_from(self.settings.prefetch.0.get()).unwrap_or(u16::MAX);
        channel.basic_qos(prefetch, Default::default()).await?;
        let mut held = FieldTable::default();
        held.insert("x-consumer-timeout".into(), milliseconds(HOLDS));
        let (tag, options) = (ShortString::default(), BasicConsumeOptions::default());
        channel.basic_consume(queue, tag, options, held).await
    }

    /// Whether the server holds back what is given back, found out once: an older one
    /// ignores what it does not know of a queue's properties, and the client does not say
    /// what it is connected to. So a classic queue is asked for with that delay, which only
    /// a quorum queue has: a server that knows the delay refuses, makes nothing and says so
    /// in its log; an older one makes a queue of this connection's own, removed at once.
    async fn holds_back(&self) -> Result<(), RabbitError> {
        const WHAT: &str = "x-delayed-retry-type";
        if self.held_back.load(Ordering::Relaxed) {
            return Ok(());
        }
        let channel = self.channel(WHAT).await?;
        let mut classic = FieldTable::default();
        classic.insert("x-queue-type".into(), text("classic"));
        classic.insert(WHAT.into(), text("returned"));
        let own = QueueDeclareOptions {
            exclusive: true,
            ..QueueDeclareOptions::default()
        };
        match (channel.queue_declare(ShortString::default(), own, classic)).await {
            Ok(made) => {
                let removed = channel.queue_delete(made.name().clone(), Default::default());
                removed.await.map_err(unmade(WHAT))?;
                Err(RabbitError::NoDelay)
            }
            Err(error) if is_refused(&error) => {
                self.held_back.store(true, Ordering::Relaxed);
                Ok(())
            }
            Err(error) => Err(unmade(WHAT)(error)),
        }
    }
}

/// Whether the server refuses a queue for its properties.
fn is_refused(error: &lapin::Error) -> bool {
    let refused = AMQPErrorKind::Soft(AMQPSoftError::PRECONDITIONFAILED);
    matches!(error.kind(), ErrorKind::ProtocolError(error) if *error.kind() == refused)
}

/// The dead letter queue of `queue`.
fn dead_letters(queue: &str) -> String {
    format!("{queue}.dead-letters")
}

impl Publish for RabbitTransport {
    type Error = RabbitError;

    /// Each page (a stored event) to the exchange under its aggregate's name, its payload
    /// the encoded page, its stream and sequence in headers. Each is sent once the server
    /// has confirmed the one before it: sent together, a refused one would be queued after
    /// its successors at the next attempt. One that is too large is
    /// [announced](crate#an-event-that-is-too-large).
    ///
    /// While the connection is lost it fails at once. An event that no handler has a queue
    /// for is published, and kept by nobody. One for several is confirmed once all their
    /// queues have it, so a queue that is full fails the publish for all, though the others
    /// may have it.
    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), RabbitError> {
        let place = taken();
        for page in pages {
            self.publish_one(stream, page, place.as_deref()).await?;
        }
        Ok(())
    }
}

impl RabbitTransport {
    async fn publish_one(
        &self,
        stream: &Cover,
        page: &EventPage,
        place: Option<&TraceContext>,
    ) -> Result<(), RabbitError> {
        let (aggregate, sequence) = (stream.aggregate.clone(), page.plain_sequence());
        let body = match page.encode_to_vec() {
            whole if whole.len() <= self.settings.max_message => whole,
            _ => page.announced().encode_to_vec(),
        };
        let (exchange, key) = (short(&self.settings.exchange)?, short(&stream.aggregate)?);
        let beside = message::of(stream, page, place);
        let sent = (self.outlet).send((exchange, key), beside, &body);
        sent.await.map_err(|why| match why {
            Unsent::Full => RabbitError::Full {
                aggregate,
                sequence,
            },
            Unsent::Unanswered => RabbitError::Unanswered {
                aggregate,
                sequence,
            },
            Unsent::Unreached(ext_err_txt) => RabbitError::Unreached {
                aggregate,
                sequence,
                ext_err_txt,
            },
            Unsent::Failed(ext_err_txt) => RabbitError::Publish {
                aggregate,
                sequence,
                ext_err_txt,
            },
        })
    }
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
