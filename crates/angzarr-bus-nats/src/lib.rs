//! angzarr over [NATS]. An aggregate has two buses there:
//! - its **command bus** in ([`CommandSender`], [`CommandReceiver`]): a command
//!   or a fact is carried to the process that has the stream, and its answer
//!   back ([request and reply]). NATS keeps neither;
//! - its **event bus** out, over JetStream: the publish side ([`Publish`]) and
//!   the feed that tells an event handler's hub of another process's events, a
//!   [durable subscriber] ([`DurableFeed`], opened by [`NatsTransport::feed`]).
//!
//! Native only: an application wires it in; `angzarr-embedded`'s core does
//! not depend on it, and stays wasm-clean. The host connects to the server, runs
//! what is to be run and gives the time.
//!
//! # The command bus
//!
//! The program that sends registers the aggregate as elsewhere:
//!
//! ```
//! # use std::sync::Arc;
//! # use angzarr_embedded::{Misconfigured, Registry, Remote, Time};
//! use angzarr_bus_nats::CommandSender;
//!
//! # fn registered(nats: async_nats::Client, time: Arc<dyn Time>) -> Result<Registry, Misconfigured> {
//! let mut registry = Registry::new();
//! registry.remote("run", Remote::new(CommandSender::new(nats, time)))?;
//! # Ok(registry)
//! # }
//! ```
//!
//! The one that has the streams listens for its whole aggregate, or for each
//! stream that it holds, and runs what it is given on a task of its own. `app`
//! is its `Arc<App>`, `stop` whatever ends when the program is to stop:
//!
//! ```
//! # use std::future::Future;
//! # use angzarr_bus_nats::NatsError;
//! # use angzarr_embedded::{CommandHandlerCoordinatorService, v1::Cover};
//! use angzarr_bus_nats::CommandReceiver;
//!
//! # async fn received(
//! #     nats: async_nats::Client,
//! #     app: impl CommandHandlerCoordinatorService + 'static,
//! #     run: Cover,
//! #     stop: impl Future<Output = ()> + Send + 'static,
//! # ) -> Result<(), NatsError> {
//! let receiver = CommandReceiver::new(nats, app);
//! let commands = receiver.stream(&run).await?;
//! let serving = tokio::spawn(commands.serve(stop));
//! // After `stop`: once the calls under way are answered, and at most 10 seconds
//! // more, whatever becomes of NATS. Then the application is shut down.
//! let _ended = serving.await;
//! # Ok(())
//! # }
//! ```
//!
//! What a caller is told of each failure is [`CommandSender`]'s table.
//!
//! **Which one receiver.** Receivers of one stream share it: the server gives
//! each message to one of them, whichever. So while two programs hold one
//! stream's store in turn, the new one listens once the old one has stopped.
//!
//! **Who may send.** The command bus asks for no credential of its own: whoever
//! may publish on a stream's subjects may command that stream, under any
//! provenance. The server's permissions are its only gate, and hold because a
//! message that names another stream than its subject is refused. The subject is
//! `angzarr-commands.<aggregate>.<edition>.<root>.<call>`: `~` before the
//! aggregate's name (each byte but a letter, a digit or `-` as `_` and two
//! lowercase hex digits), `_` for no edition, `~` before the root's lowercase
//! hex, and `Handle`, `HandleSync`, `Record` or `RecordSync`. A connection needs:
//! - **to send**: to publish on `angzarr-commands.~seat.>`, or on
//!   `angzarr-commands.~seat._.~<root>.*` for one stream, which [`command_subject`]
//!   writes; and to subscribe to its inbox, `_INBOX.>`. Give each connection an inbox prefix of its own
//!   (`ConnectOptions::custom_inbox_prefix`), or one reads another's answers;
//! - **to receive**: to subscribe to the same subjects, in the queue `angzarr`;
//!   to publish and subscribe on its own inbox, where a stop hears that nothing
//!   more can come ([`Commands::serve`]); and to publish its answers, either on
//!   its senders' inboxes, or by `allow_responses`, its `expires` (two minutes
//!   unless it is set) longer than a call may take.
//!
//! What the server forbids, it tells the client later, and the client its host
//! (`async_nats::Event::ServerError`): a sender's call ends with its limit, and a
//! receiver that may not listen hears nothing.
//!
//! **What a sender can have a receiver publish.** The one that asks names the
//! subject of its answer. The receiver answers nothing under the command bus's
//! own prefix, and publishes on any other that the server lets it. Under
//! `allow_responses` that is every subject, one that its permissions `deny` too:
//! so a sender can put an answer on a subject that is forbidden to it, an
//! event's say. What bounds it is permission on the senders' inboxes in place of
//! `allow_responses`: then an answer goes to an inbox or nowhere.
//!
//! **A connection that is lost during a call.** `allow_responses` is the
//! connection's: a receiver whose connection is made anew before it answers may
//! no longer answer, though within `expires`. Its sender waits out its limit and
//! sends the message again, under the same id. Permission on the senders'
//! inboxes has no such gap.
//!
//! **Size.** The server's `max_payload`, 1 MiB unless its host raises it, holds
//! for a message and for its answer, each with its headers. A stream's names may
//! make a subject of 3840 bytes: a server takes a line of 4096
//! (`max_control_line`).
//!
//! # The event bus
//!
//! **Positions are angzarr's, never the broker's.** Where a handler is in a
//! stream is its own position, kept with it. A durable consumer remembers only
//! which messages the server has yet to bring: a message is answered once the
//! handler's position past its event is saved, or the dead letter of an event before
//! it, and one that comes again is dropped by the position.
//!
//! **What JetStream adds, kept here and out of the port:**
//! - one subject per stream, `<prefix>.<aggregate>.<edition>.<root>`
//!   (`subject.rs`), so a consumer filters its aggregates and JetStream keeps
//!   each stream's order;
//! - message-id dedup of a publish repeated within the stream's duplicate
//!   window (`Nats-Msg-Id`, the subject and the sequence); a handler drops
//!   repeats by its position anyway;
//! - retention that refuses a new publish rather than discarding what a
//!   consumer has not taken (`discard: new`): a full stream fails the
//!   publish, and loses nothing committed, which a handler reads
//!   from the store when a later event of its stream arrives.
//!
//! **On the server** a message is the event page's protobuf, its event under
//! its type URL.
//!
//! **What it cannot read.** A message whose body is no event page still names
//! its stream and sequence, by its subject and its id, so the hub is told of
//! the event and reads it from the store. One whose subject this adapter does
//! not write names nothing, and one that names an edition a stream that nobody
//! knows: such a message is terminated, never told, and logged at warn under
//! [`TERMINATED`], naming its subject (`subject`) and the JetStream stream
//! (`stream`).
//!
//! ## What a handler can miss
//!
//! The stream keeps a message for [`Settings::max_age`], an hour by default,
//! whether or not every consumer has had it. One that goes first is never told
//! of, and nothing says so: no error, no dead letter, no log. Its event is in the
//! store, and its handler is given it with the next event of its stream; a
//! stream that never has another stays behind. So the retention is
//! - **how long a handler may be away.** One that returns later is brought what
//!   the stream still holds, whether its consumer was kept or made again;
//! - **how far behind an attached handler may be.** While its window is full
//!   ([`Settings::window`]) the server brings it nothing more, and what waits
//!   there grows old. A slow handler misses events though it was never away.
//!
//! A host sets it above the longest absence and the longest delay it expects,
//! and [`Settings::max_bytes`] to hold as much.
//!
//! # Dependencies
//!
//! - `angzarr-proto-transport-distributed`: `CommandHandlerCoordinatorService`,
//!   which the command bus is asked by and calls, and its messages;
//!   `angzarr-proto-status`: how an error crosses, as over gRPC;
//!   `angzarr-coordinator-base`: this crate's errors as coded ones.
//! - `tonic` (its codegen alone, no transport): the status in which
//!   `angzarr-proto-status` has an error.
//! - `async-nats`, NATS's official Rust client (owner ruling:
//!   JetStream is embedded's bus), on its `jetstream` feature, TLS by
//!   `ring`.
//! - `tokio` (`sync`): the feed's lock over the consumer's messages;
//!   async-nats runs on tokio already.
//! - `futures-util`: `StreamExt::next` over the messages that async-nats
//!   yields as a `futures` stream, and the calls that a receiver has under way.
//! - `prost`: the protobuf bytes of what a message carries.
//! - `tracing` (the workspace's): a message on the feed's subjects that it
//!   cannot read is terminated with no caller to answer, so the
//!   termination is a `tracing` event under [`TERMINATED`], for whatever
//!   subscriber the application installs (none, no output).
//!
//! [NATS]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#nats
//! [request and reply]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#request-reply
//! [durable subscriber]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#durable-subscriber

mod commands;
mod durable;
mod error;
mod receiver;
mod sender;
mod subject;

use angzarr_proto::time::{SignedDuration, TimeLimit};

use angzarr_bus::{Publish, Scope};
use angzarr_proto::v1::{Cover, EventPage};
use async_nats::connection::State;
use async_nats::jetstream::consumer::{pull, AckPolicy, DeliverPolicy};
pub use async_nats::jetstream::stream::StorageType;
use async_nats::jetstream::stream::{self, DiscardPolicy};
use async_nats::jetstream::{self, message::PublishMessage, ErrorCode};
use prost::Message as _;

pub use durable::{DurableFeed, Ticket};
pub use error::NatsError;
pub use receiver::{CommandReceiver, Commands};
pub use sender::CommandSender;
pub use subject::command_subject;

/// This crate's en-US messages, its name first: what an edge's catalog
/// embeds to render its diagnostics.
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// The `tracing` target of a message on the feed's subjects that it
/// terminated, not one it can read.
pub const TERMINATED: &str = "angzarr_bus_nats::terminated";

/// How long the stream keeps a message by default: the feed is live, and
/// a subscriber behind it is filled from the store when an event of the
/// stream arrives.
const MAX_AGE: SignedDuration = SignedDuration::from_secs(60 * 60);

/// The stream's size by default.
const MAX_BYTES: i64 = 256 * 1024 * 1024;

/// Where the adapter keeps events on the server, and how a session
/// consumes them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// The JetStream stream's name.
    pub stream: String,
    /// The subjects' first token: every event is under `<prefix>.>`.
    pub prefix: String,
    /// How long the server waits for a message's answer before it sends it
    /// again ([`AckWait`]). Only what a handler has, or what waits for its
    /// turn, is unanswered for long: a held root's messages are not. Each time
    /// they come again they cost their bytes and no more.
    ///
    /// [`AckWait`]: https://docs.nats.io/learn/jetstream/acknowledgment
    pub ack_wait: SignedDuration,
    /// How many messages of a consumer may be unanswered at once: at it the
    /// server sends nothing more, of any stream, until one is answered
    /// ([`MaxAckPending`]). It bounds what a hub holds of the consumer, too.
    /// 1,000 by default.
    ///
    /// [`MaxAckPending`]: https://docs.nats.io/nats-concepts/jetstream/consumers
    pub window: usize,
    /// How long the server keeps a consumer nobody asks for messages
    /// ([`InactiveThreshold`]): a session that never returns leaves none for
    /// ever. One that is attached is asked all the time, however quiet its
    /// streams are. By default as long as [`max_age`](Settings::max_age)'s: a
    /// consumer made anew after that begins with all the stream holds, which
    /// is what the old one had yet to bring. Zero for ever.
    ///
    /// [`InactiveThreshold`]: https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md
    pub idle: SignedDuration,
    /// The stream's size limit in bytes, `-1` for none: at it, a publish is
    /// refused (the event stays committed, read from the store as a
    /// failed publish's is: [`Publish`]). 256 MiB by default.
    pub max_bytes: i64,
    /// The stream's limit in messages, `-1` for none: at it, a publish is
    /// refused.
    pub max_messages: i64,
    /// How long a message is kept, zero for ever: older ones are removed,
    /// read by a consumer or not, and nothing says so ([what a handler can
    /// miss](crate#what-a-handler-can-miss)). An hour by default: the stream is
    /// the live feed, not the log.
    pub max_age: SignedDuration,
    /// How many servers of a cluster keep each message (at most 5). 1 by
    /// default, with which an event the server said it stored can be gone: it
    /// answers before the message is on the disk, which it [syncs every two
    /// minutes][sync], so a machine that loses its power loses what came since;
    /// and with [`StorageType::Memory`] a restart loses all. The publisher's
    /// position is past those events, and does not send them again. More
    /// replicas, on machines that do not fail together, or `sync_interval:
    /// always` on the server, close this.
    ///
    /// [sync]: https://docs.nats.io/running-a-nats-service/configuration
    pub replicas: usize,
    /// Where the server keeps the stream: files, or memory.
    pub storage: StorageType,
    /// How long a publish's message id is remembered to [drop a repeat][ids];
    /// zero for the server's default, two minutes. The id is the event's stream
    /// and sequence, not its content. An event store put back from a backup
    /// writes other events at sequences it had used: one published within this
    /// time of the old one is answered as stored, and the server keeps the old
    /// one. A host that puts a store back lets this time pass before it
    /// publishes.
    ///
    /// [ids]: https://docs.nats.io/learn/jetstream/publishing
    pub duplicate_window: SignedDuration,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            stream: "ANGZARR".to_string(),
            prefix: "angzarr".to_string(),
            ack_wait: SignedDuration::from_secs(30),
            window: 1000,
            idle: MAX_AGE,
            max_bytes: MAX_BYTES,
            max_messages: -1,
            max_age: MAX_AGE,
            replicas: 1,
            storage: StorageType::File,
            duplicate_window: SignedDuration::ZERO,
        }
    }
}

/// The feeds and the publish side over one JetStream stream. See the
/// crate.
#[derive(Clone)]
pub struct NatsTransport {
    context: jetstream::Context,
    settings: Settings,
}

/// Its settings: the context shows nothing of use.
impl std::fmt::Debug for NatsTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsTransport")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl NatsTransport {
    /// Over `client`'s JetStream, as `settings` say. The stream is made or
    /// brought to them by [`NatsTransport::ensure_stream`].
    pub fn new(client: async_nats::Client, settings: Settings) -> NatsTransport {
        NatsTransport::with_context(jetstream::new(client), settings)
    }

    /// Over the JetStream `context` the host built (its domain or API
    /// prefix, for a leaf node or an account's JetStream), as `settings`
    /// say.
    pub fn with_context(context: jetstream::Context, settings: Settings) -> NatsTransport {
        NatsTransport { context, settings }
    }

    /// Its settings.
    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// Create the stream, or bring it to the settings: its subjects, limits,
    /// replicas, storage, duplicate window and `discard: new`. Opt-in: a
    /// host that configures the stream itself does not call it.
    pub async fn ensure_stream(&self) -> Result<(), NatsError> {
        let settings = &self.settings;
        let config = stream::Config {
            name: settings.stream.clone(),
            subjects: vec![format!("{}.>", settings.prefix)],
            discard: DiscardPolicy::New,
            max_bytes: settings.max_bytes,
            max_messages: settings.max_messages,
            max_age: TimeLimit::from(settings.max_age).into(),
            num_replicas: settings.replicas,
            storage: settings.storage,
            duplicate_window: TimeLimit::from(settings.duplicate_window).into(),
            ..stream::Config::default()
        };
        let made = self.context.create_or_update_stream(config).await;
        made.map(drop).map_err(|error| NatsError::Stream {
            stream: settings.stream.clone(),
            ext_err_txt: error.to_string(),
        })
    }

    /// Open the messages of `consumer`, the durable consumer of that name, of
    /// `scope`'s streams: what [`Hub::attach`] takes. The name is the host's:
    /// the component and its instance, of letters, digits, `-` and `_`. One
    /// process at a time reads one name; the server would [split its
    /// messages](https://docs.nats.io/learn/jetstream/worker-pool) between
    /// two.
    ///
    /// Where the server has no such consumer, one is made that begins with
    /// everything the stream still holds; the handler's positions drop what it
    /// has handled. Where it has, the consumer keeps its place and is brought
    /// to the settings ([`Settings`], and `scope`), and to no limit of
    /// deliveries. What it does not bring, being before that place, is read
    /// from the store when its stream next has an event, as any gap is: a
    /// message dropped at a limit the consumer had, or one of an aggregate that
    /// is new in `scope`.
    ///
    /// Once this returns, what is published is delivered, if the handler comes to
    /// it while the stream [still holds it](crate#what-a-handler-can-miss).
    ///
    /// # Errors
    ///
    /// [`NatsError::Consumer`]: the server did not answer or refused, for the
    /// name, or because the consumer there begins elsewhere or is answered in
    /// another way, which [cannot be
    /// changed](https://docs.nats.io/learn/jetstream/policies): the host
    /// removes it first.
    ///
    /// [`Hub::attach`]: angzarr_bus::event_hub::Hub::attach
    pub async fn feed(&self, consumer: &str, scope: &Scope) -> Result<DurableFeed, NatsError> {
        let failed = |error: &dyn std::fmt::Display| NatsError::Consumer {
            subscription: consumer.to_string(),
            ext_err_txt: error.to_string(),
        };
        let stream = &self.settings.stream;
        let config = self.durable(consumer, scope);
        let opened = self.context.create_consumer_on_stream(config, stream).await;
        let opened: jetstream::consumer::PullConsumer = opened.map_err(|error| failed(&error))?;
        let pulling = opened.stream().max_messages_per_batch(self.settings.window);
        let messages = pulling.messages().await.map_err(|error| failed(&error))?;
        Ok(DurableFeed {
            consumer: consumer.to_string(),
            prefix: self.settings.prefix.clone(),
            stream: stream.clone(),
            messages: tokio::sync::Mutex::new(messages),
        })
    }

    /// Remove the durable consumer named `consumer`, which will not be opened
    /// again: its session has ended. One that is not there is removed already.
    /// A feed of it that is open fails.
    ///
    /// # Errors
    ///
    /// [`NatsError::Close`]: the server refused, or did not answer. It may have
    /// removed the consumer, or do so yet: a client that is not connected sends
    /// the request when it is again.
    pub async fn remove_consumer(&self, consumer: &str) -> Result<(), NatsError> {
        let stream = &self.settings.stream;
        let removed = (self.context)
            .delete_consumer_from_stream(consumer, stream)
            .await;
        match removed {
            Ok(_) => Ok(()),
            Err(error) if is_gone(&error) => Ok(()),
            Err(error) => Err(NatsError::Close {
                subscription: consumer.to_string(),
                ext_err_txt: error.to_string(),
            }),
        }
    }

    /// The durable consumer `name`, as [`NatsTransport::feed`] makes it.
    fn durable(&self, name: &str, scope: &Scope) -> pull::Config {
        let aggregates = scope.aggregates().iter();
        pull::Config {
            durable_name: Some(name.to_string()),
            deliver_policy: DeliverPolicy::All,
            ack_policy: AckPolicy::Explicit,
            ack_wait: TimeLimit::from(self.settings.ack_wait).into(),
            // At a limit the server drops the message for this consumer, and
            // tells nobody who listens.
            max_deliver: -1,
            max_ack_pending: i64::try_from(self.settings.window).unwrap_or(i64::MAX),
            inactive_threshold: TimeLimit::from(self.settings.idle).into(),
            filter_subjects: aggregates
                .map(|aggregate| subject::of_aggregate(&self.settings.prefix, aggregate))
                .collect(),
            ..pull::Config::default()
        }
    }
}

/// Whether `error` says that there is no such consumer.
fn is_gone(error: &stream::ConsumerError) -> bool {
    matches!(error.kind(), stream::ConsumerErrorKind::JetStream(error)
        if error.error_code() == ErrorCode::CONSUMER_NOT_FOUND)
}

impl Publish for NatsTransport {
    type Error = NatsError;

    /// Each page (a stored event) to its stream's
    /// subject, its payload the encoded page and its
    /// message id the subject and plain sequence. Each is sent once the server
    /// has stored the one before it: sent together, a refused one would be
    /// stored after its successors at the next attempt ([the order
    /// trap](https://docs.nats.io/learn/jetstream/advanced-publishing)).
    ///
    /// While the client is not connected it fails at once. The client would
    /// keep the message to send later, and the caller would wait out the
    /// context's timeout to learn what is known already, with every other
    /// stream waiting for its turn. A server that is connected and does not
    /// answer costs that timeout.
    async fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> Result<(), NatsError> {
        let subject = subject::of(&self.settings.prefix, stream);
        let failed = |sequence: u64, error: &dyn std::fmt::Display| NatsError::Publish {
            subject: subject.clone(),
            sequence,
            ext_err_txt: error.to_string(),
        };
        for page in pages {
            let sequence = page.plain_sequence();
            let connection = self.context.client().connection_state();
            if connection != State::Connected {
                return Err(failed(sequence, &connection));
            }
            let outgoing = PublishMessage::build()
                .payload(page.encode_to_vec().into())
                .message_id(subject::message_id(&subject, sequence));
            let sent = self.context.send_publish(subject.clone(), outgoing).await;
            let stored = sent.map_err(|error| failed(sequence, &error))?;
            stored.await.map_err(|error| failed(sequence, &error))?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
