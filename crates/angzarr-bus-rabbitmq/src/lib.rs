//! angzarr's event bus over RabbitMQ, 4.4 or later: the publish side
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
//! A message is the event page's protobuf. Its headers `angzarr-aggregate`, `angzarr-root`
//! (hex) and `angzarr-sequence` name the event, so a copy whose body is damaged still says
//! which it is of. One that cannot be read is asked for again, and logged at warn under
//! [`UNREADABLE`]; it is done once its event is handled. One that names no event of
//! angzarr's comes again until an operator removes it.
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
//! - **A delay for each message that is given back.** AMQP 0.9.1, which the client speaks,
//!   has none: [delayed retry](https://www.rabbitmq.com/docs/quorum-queues#delayed-retry)
//!   is one delay for the whole queue. So a message that is asked for again is put at the end
//!   of its queue as a [delayed message](https://www.rabbitmq.com/docs/quorum-queues#delayed-messages),
//!   and the one that was brought is let go once the server has confirmed the other. It
//!   holds no place in a prefetch while it waits. An end in between leaves two, and the
//!   position drops one. The cost: the whole message travels and is written again each
//!   time. Its time is told by the host's clock and kept by the server's, so the two are to
//!   agree to well within the hub's pauses. Servers before 4.4 ignore the time;
//!   [`RabbitTransport::feed`] finds out and refuses them.
//! - **Word that a message is still worked on.** A consumer that holds one for 30 minutes
//!   loses it, by default. Each feed asks for 30 days ([`HOLDS`]).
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
//!   the queue's length, not among those given out.
//!
//! # What the operator sets
//!
//! By [policy](https://www.rabbitmq.com/docs/policies), as `^angzarr\.`: `delivery-limit`,
//! and `expires` for queues that nobody reads. A length limit makes the server refuse
//! publishes ([`RabbitError::Refused`]), and one full queue refuses them for the handlers
//! of the same aggregate too. A message's TTL would move events that only wait to the dead
//! letter queue.
//!
//! # In a release
//!
//! Opening a feed adds aggregates to the queue and never takes one away, so an old copy that
//! connects again does not keep events from a new one. An aggregate that a handler no longer
//! reads stays bound, and its messages come back again and again: once the last old copy is
//! gone, an operator removes the binding with the server's tools.
//!
//! # Dependencies
//!
//! - `lapin`, the RabbitMQ client (owner ruling), with no runtime and no TLS of its own:
//!   the host's connections have both. Its `amq-protocol` crates are BSD-2-Clause.
//! - `tokio` (`sync`): the locks held while a message or the server's word is waited for,
//!   and the channel from an answer to [`RabbitFeed`]'s `keep`. It starts no runtime.
//! - `futures-util`: the messages, which lapin yields as a `futures` stream, and the
//!   messages that are being given back.
//! - `prost`: the protobuf bytes of an event page.
//! - `tracing` (the workspace's): a message that cannot be read has no caller, so it is an
//!   event under [`UNREADABLE`], for whatever subscriber the application installs.

mod error;
mod feed;
mod message;
mod outlet;

use std::sync::{Arc, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::Prefetch;
use angzarr_bus::{Publish, Scope, Time};
use angzarr_proto::time::{SignedDuration, TimeLimit};
use angzarr_proto::v1::{Cover, EventPage};
use lapin::options::{
    BasicConsumeOptions, BasicGetOptions, ExchangeDeclareOptions, QueueDeclareOptions,
    QueueDeleteOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Channel, Consumer, ExchangeKind};
use prost::Message as _;
use tokio::sync::{mpsc, Mutex};

/// The client that the host connects with, at the version whose connections this crate
/// takes.
pub use lapin;

pub use error::RabbitError;
pub use feed::{RabbitFeed, Ticket};

use outlet::{Outlet, To, Unsent};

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
pub const HOLDS: SignedDuration = SignedDuration::from_hours(30 * 24);

/// The host's connections to the server.
///
/// **Two, for the server stops reading from one that publishes** while it is short of
/// memory or disk ([alarms](https://www.rabbitmq.com/docs/alarms)). Over one alone the
/// answers would then not reach it either, and what is handled would not be removed,
/// which is what frees the disk.
///
/// **The host makes them again.** One that is lost ends the feeds over it and fails every
/// publish. The host then opens another, gives it to the transport
/// ([`RabbitTransport::reconnected`]) and opens its feeds again. The client's own recovery
/// (`ConnectionProperties::enable_auto_recover`) does not stand in for that: lapin 4.13.1
/// gives up for good, whatever its backoff says, once an attempt is accepted and then
/// closed, as a proxy does while the server starts.
#[derive(Clone)]
pub struct Connections {
    /// What events are published over, and messages given back.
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
    /// it tells no client. One that is larger is refused here. The server would close the
    /// channel, and with it fail what others publish at that moment.
    pub max_message: usize,
    /// How long the server may take to confirm a message. 30 seconds by default.
    pub answer_within: SignedDuration,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            exchange: "angzarr".to_string(),
            prefetch: Prefetch::default(),
            max_message: 16 * 1024 * 1024,
            answer_within: SignedDuration::from_secs(30),
        }
    }
}

/// The feeds and the publish side over one exchange. See the crate.
pub struct RabbitTransport {
    connections: Arc<Current>,
    settings: Settings,
    time: Arc<dyn Time>,
    outlet: Outlet,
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

fn text(value: &str) -> AMQPValue {
    AMQPValue::LongString(value.into())
}

/// The properties of a queue, `quorum` among them.
fn quorum<const N: usize>(others: [(&str, AMQPValue); N]) -> FieldTable {
    let mut properties = FieldTable::default();
    properties.insert("x-queue-type".into(), text("quorum"));
    for (name, value) in others {
        properties.insert(name.into(), value);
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
        RabbitTransport {
            outlet: outlet(&connections, &settings, &time),
            connections,
            settings,
            time,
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
        let channel = self.channel(name).await?;
        let made = channel.exchange_declare(
            name.as_str().into(),
            ExchangeKind::Direct,
            options,
            FieldTable::default(),
        );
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
    /// [`RabbitError::Topology`]: the server refused, or a queue of that name has other
    /// properties.
    pub async fn ensure_queue(&self, consumer: &str, scope: &Scope) -> Result<(), RabbitError> {
        self.ensure_exchange().await?;
        let queue = self.queue(consumer);
        let dead = format!("{queue}.dead-letters");
        let channel = self.channel(&queue).await?;
        let declared = |name: &str, properties: FieldTable| {
            channel.queue_declare(name.into(), QueueDeclareOptions::durable(), properties)
        };
        declared(&dead, quorum([])).await.map_err(unmade(&dead))?;
        let properties = quorum([
            ("x-dead-letter-exchange", text("")),
            ("x-dead-letter-routing-key", text(&dead)),
            // It is on the one before it is gone from the other, which asks for the
            // third.
            ("x-dead-letter-strategy", text("at-least-once")),
            ("x-overflow", text("reject-publish")),
        ]);
        let made = declared(&queue, properties).await;
        made.map_err(unmade(&queue))?;
        for aggregate in scope.aggregates() {
            let bound = channel.queue_bind(
                queue.as_str().into(),
                self.settings.exchange.as_str().into(),
                aggregate.as_str().into(),
                Default::default(),
                FieldTable::default(),
            );
            bound.await.map_err(unmade(&queue))?;
        }
        Ok(())
    }

    /// Open the messages of `consumer`, of `scope`'s streams: what [`Hub::attach`] takes.
    /// The name is the component's alone: its copies all open the same queue, and the
    /// server splits its messages between them. Two names would each be brought every
    /// event. The queue is made if it is not there ([`RabbitTransport::ensure_queue`]).
    ///
    /// # Errors
    ///
    /// - [`RabbitError::NoDelay`]: the server is older than 4.4. It would bring a message
    ///   that is asked for again at once, and so without end.
    /// - [`RabbitError::Topology`], [`RabbitError::Consume`]: the server refused.
    ///
    /// [`Hub::attach`]: angzarr_bus::event_hub::Hub::attach
    pub async fn feed(&self, consumer: &str, scope: &Scope) -> Result<RabbitFeed, RabbitError> {
        self.holds_back().await?;
        self.ensure_queue(consumer, scope).await?;
        let queue = self.queue(consumer);
        let channel = self.channel(&queue).await?;
        let opened = self.consumed(&channel, &queue).await;
        let messages = opened.map_err(|error| RabbitError::Consume {
            queue: queue.clone(),
            ext_err_txt: error.to_string(),
        })?;
        let (again, agains) = mpsc::unbounded_channel();
        Ok(RabbitFeed {
            queue,
            _channel: channel,
            messages: Mutex::new(messages),
            outlet: outlet(&self.connections, &self.settings, &self.time),
            time: Arc::clone(&self.time),
            again,
            agains: Mutex::new(agains),
        })
    }

    async fn consumed(&self, channel: &Channel, queue: &str) -> lapin::Result<Consumer> {
        let prefetch = u16::try_from(self.settings.prefetch.0.get()).unwrap_or(u16::MAX);
        channel.basic_qos(prefetch, Default::default()).await?;
        let mut held = FieldTable::default();
        let longest = i64::try_from(HOLDS.as_millis()).unwrap_or(i64::MAX);
        held.insert("x-consumer-timeout".into(), AMQPValue::LongLongInt(longest));
        let options = BasicConsumeOptions::default();
        channel
            .basic_consume(queue.into(), "".into(), options, held)
            .await
    }

    /// Whether the server keeps a message back until its time, tried on a queue that is
    /// there for that alone: an older one ignores the header that asks for it, and the
    /// client does not say what it is connected to.
    async fn holds_back(&self) -> Result<(), RabbitError> {
        let (now, draw) = (self.time.now().as_nanosecond(), self.time.draw());
        let name = format!("{}.delay-check.{now}-{draw}", self.settings.exchange);
        let made = self.connections.publishes().create_channel().await;
        let channel = made.map_err(unmade(&name))?;
        let brought = self.brought_early(&channel, &name).await;
        match brought.map_err(unmade(&name))? {
            true => Err(RabbitError::NoDelay),
            false => Ok(()),
        }
    }

    async fn brought_early(&self, channel: &Channel, name: &str) -> lapin::Result<bool> {
        // Gone by itself too, should this end before it is removed.
        let unused = quorum([("x-expires", AMQPValue::LongLongInt(60_000))]);
        let options = QueueDeclareOptions::durable();
        channel.queue_declare(name.into(), options, unused).await?;
        channel.confirm_select(Default::default()).await?;
        let later = self.time.now().checked_add(HOLDS);
        let later = later.unwrap_or(angzarr_proto::time::Timestamp::MAX);
        let properties = message::not_before(&BasicProperties::default(), later);
        let sent =
            channel.basic_publish("".into(), name.into(), Default::default(), b"", properties);
        sent.await?.await?;
        let got = channel.basic_get(name.into(), BasicGetOptions { no_ack: true });
        let brought = got.await?.is_some();
        let options = QueueDeleteOptions::default();
        channel.queue_delete(name.into(), options).await?;
        Ok(brought)
    }
}

fn outlet(connections: &Arc<Current>, settings: &Settings, time: &Arc<dyn Time>) -> Outlet {
    let within = Duration::from(TimeLimit::from(settings.answer_within));
    Outlet::of(Arc::clone(connections), within, Arc::clone(time))
}

impl Publish for RabbitTransport {
    type Error = RabbitError;

    /// Each page (a stored event) to the exchange under its aggregate's name, its payload
    /// the encoded page, its stream and sequence in headers. Each is sent once the server
    /// has confirmed the one before it: sent together, a refused one would be queued after
    /// its successors at the next attempt.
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
        for page in pages {
            self.publish_one(stream, page).await?;
        }
        Ok(())
    }
}

impl RabbitTransport {
    async fn publish_one(&self, stream: &Cover, page: &EventPage) -> Result<(), RabbitError> {
        let (aggregate, sequence) = (stream.aggregate.clone(), page.plain_sequence());
        let body = page.encode_to_vec();
        if body.len() > self.settings.max_message {
            let bytes = |size: usize| u64::try_from(size).unwrap_or(u64::MAX);
            return Err(RabbitError::TooLarge {
                aggregate,
                sequence,
                size: bytes(body.len()),
                limit: bytes(self.settings.max_message),
            });
        }
        let to = To {
            exchange: &self.settings.exchange,
            key: &stream.aggregate,
            mandatory: false,
        };
        let sent = self.outlet.send(to, message::of(stream, sequence), &body);
        sent.await.map_err(|why| match why {
            Unsent::Refused => RabbitError::Refused {
                aggregate,
                sequence,
            },
            Unsent::Unanswered => RabbitError::Unanswered {
                aggregate,
                sequence,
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
