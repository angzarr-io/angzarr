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
//! which messages the server has yet to bring: a message is answered done once the
//! handler's position past its event is saved, and one that comes again after that is
//! dropped by the position. Whatever else becomes of its event (it failed, it waits
//! behind one that did, its handler is suspended), the server keeps the message and
//! brings it again.
//!
//! **Several copies of a handler** open one consumer, named after the component
//! alone ([`NatsTransport::feed`]), and the server gives each message to one of
//! them. For as long as a copy works on an event, or holds it waiting for its turn,
//! its feed says so to the server, which otherwise gives the message to
//! another after [`Settings::ack_wait`]. What a copy that died or stopped had not
//! answered goes to another after that wait, and no sooner.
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
//!   publish, and loses nothing committed, which goes out once there is room.
//!
//! **On the server** a message is the event page's protobuf (`io.angzarr.v1.EventPage`), its
//! event under its type URL. Other programs may read it, so its subject, above, and these
//! headers stay as they are:
//!
//! | Header | Says | There |
//! |---|---|---|
//! | `Nats-Msg-Id` | which event it is: `<subject>:<sequence>` | always |
//! | `angzarr-format` ([`format::HEADER`](angzarr_bus::format::HEADER)) | the format of the event's business content, as the page's `serialization` names it: `protobuf` or another name ([`angzarr_bus::format`]) | always; a message without it is protobuf |
//! | `traceparent`, `tracestate` | the trace | where whoever recorded the event stands in one |
//!
//! A message whose `angzarr-format` says something else than its page cannot be read. An event
//! that is announced names the format that its content has in the store. A deleted stream's last
//! event is angzarr's own message, so it is `protobuf`.
//!
//! **The trace** that a message belongs to, a question of the command bus as well as an
//! event, is in the headers of W3C Trace Context, `traceparent` and `tracestate`, where
//! whoever sends it stands in one ([`angzarr_ports::trace`]).
//!
//! **What it cannot read** is a copy that says nothing of its event, which may be
//! whole in the store: it is no failure of the event's. Such a message is asked for
//! again, as often as it comes, and logged at warn under [`UNREADABLE`], naming its
//! subject (`subject`) and the JetStream stream (`stream`). The event itself is handed
//! from the store once a later one of its stream shows that it is missing. The
//! message's subject and id name its event still, so it is done once that is handled.
//! One whose subject this adapter does not write names none, nor does one of an
//! edition, a stream that nobody knows: it comes again until the stream lets it go
//! ([`Settings::max_age`]) or the host's [`Settings::max_deliver`] ends it.
//!
//! ## An event that is too large
//!
//! The server takes no message above its `max_payload`, headers included. Such an
//! event is announced: its message has the page's sequence, the name of its content's
//! format and nothing else, and its
//! feed tells of it without a page. Its handler reads it from its source, as any event
//! that is missing, so it waits where the source is away.
//!
//! ## An event that the server does not take
//!
//! What it says decides what the publisher does ([`PublishFault`](angzarr_bus::PublishFault)):
//!
//! | What the server or the client says | The error | It is |
//! |---|---|---|
//! | not connected; no answer in time; the request dropped; no stream listens on the subject | [`NatsError::Unreached`] | away |
//! | [10077](https://github.com/nats-io/nats-server/blob/main/server/errors.json), the stream could not store it: its limit of messages or bytes, or the server's disk | [`NatsError::Full`] | full |
//! | 10002, the account is at its limit; 10023, the server is | [`NatsError::Full`] | full |
//! | 10167, the stream is sent more than it stores, and the message was dropped | [`NatsError::Full`] | full |
//! | anything else, such as 10054, larger than the stream takes | [`NatsError::Publish`] | there, and refuses this event |
//!
//! ## What a handler can miss
//!
//! The stream keeps a message for [`Settings::max_age`], seven days by default,
//! whether or not every consumer has had it. One that goes first is never told
//! of, and nothing says so: no error, no dead letter, no log. Its event is in the
//! store, and its handler is given it with the next event of its stream; a
//! stream that never has another stays behind. So the retention is
//! - **how long a handler may be away.** One that returns later is brought what
//!   the stream still holds, whether its consumer was kept or made again;
//! - **how far behind an attached handler may be**: what waits for its turn, or
//!   behind an event that failed, grows old too. A slow handler misses events though
//!   it was never away.
//!
//! A host sets it above the longest absence and the longest delay it expects,
//! and [`Settings::max_bytes`], if it sets one, to hold as much.
//!
//! ## When the window is full
//!
//! A message that was brought and is not done holds a place in its consumer's window
//! ([`Settings::window`]), one that waits out a delay as well. So the events behind
//! one that failed fill it, of that stream and of all the others that stopped. While
//! it is full the server brings the handler **nothing new, of any stream**, whichever
//! copy asks, and says so to nobody; what it brought before it goes on bringing again,
//! each at its time. It goes on once one is done: the event that failed is handled, or
//! skipped by a person. How many places are taken is the consumer's
//! `num_ack_pending`, for the host to watch.
//!
//! # A server that is away
//!
//! The host's client makes its connection again by itself, and says nothing louder than
//! an event to the host's callback. A [`ConnectionWatch`] there tells the host's measures
//! whether the connection stands and how often it was lost, and alerts once it stays away.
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
//! - `tokio` (`sync`): the feed's lock over the consumer's messages, held while
//!   one is waited for;
//!   async-nats runs on tokio already.
//! - `futures-util`: `StreamExt::next` over the messages that async-nats
//!   yields as a `futures` stream, and the calls that a receiver has under way.
//! - `prost`: the protobuf bytes of what a message carries.
//! - `angzarr-ports`: the trace beside a message ([`angzarr_ports::trace`]), and the
//!   host's measures, which a [`ConnectionWatch`] tells.
//! - `tracing` (the workspace's): a message on the feed's subjects that it
//!   cannot read is nobody's failure and has no caller, so it
//!   is a `tracing` event under [`UNREADABLE`], for whatever
//!   subscriber the application installs (none, no output); and a server that stays
//!   away is one under [`CONNECTION`].
//!
//! [NATS]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#nats
//! [request and reply]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#request-reply
//! [durable subscriber]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#durable-subscriber

mod commands;
mod durable;
mod error;
mod pulls;
mod receiver;
mod sender;
mod subject;
mod trace;
mod watch;

use std::sync::Arc;

use angzarr_bus::event_hub::{AnyFeed, Feeds, Prefetch};
use angzarr_bus::{format, Publish, Scope, Time};
use angzarr_ports::trace::taken;
use angzarr_proto::time::{SignedDuration, TimeLimit};
use angzarr_proto::v1::{Cover, EventPage};
use angzarr_proto::BoxFuture;
use async_nats::connection::State;
use async_nats::jetstream::consumer::{pull, AckPolicy, DeliverPolicy};
use async_nats::jetstream::context::{PublishAckFuture, PublishError, PublishErrorKind};
pub use async_nats::jetstream::stream::StorageType;
use async_nats::jetstream::stream::{self, DiscardPolicy};
use async_nats::jetstream::{self, message::PublishMessage, ErrorCode};
use async_nats::{HeaderMap, HeaderValue};
use coded_diagnostic::Report;
use prost::Message as _;

pub use durable::{DurableFeed, Ticket};
pub use error::NatsError;
pub use receiver::{CommandReceiver, Commands};
pub use sender::CommandSender;
pub use subject::command_subject;
pub use watch::ConnectionWatch;

use pulls::Pulls;

/// This crate's en-US messages, its name first: what an edge's catalog
/// embeds to render its diagnostics.
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// The `tracing` target of a message on the feed's subjects that it
/// cannot read.
pub const UNREADABLE: &str = "angzarr_bus_nats::unreadable";

/// The `tracing` target of a connection that stays away ([`ConnectionWatch`]).
pub const CONNECTION: &str = "angzarr_bus_nats::connection";

/// How long the stream keeps a message by default: a handler that was away over a
/// long weekend is brought what it missed.
const MAX_AGE: SignedDuration = SignedDuration::from_hours(7 * 24);

/// Where the adapter keeps events on the server, and how a component
/// consumes them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// The JetStream stream's name.
    pub stream: String,
    /// The subjects' first token: every event is under `<prefix>.>`.
    pub prefix: String,
    /// How long the server waits for a message's answer before it sends it
    /// again, to any copy of the handler ([`AckWait`]). What a handler has, and what
    /// waits for its turn, may take longer: the feed says so in time. So it is how
    /// long the events wait that a copy had when it died or stopped. 30 seconds by
    /// default.
    ///
    /// [`AckWait`]: https://docs.nats.io/learn/jetstream/acknowledgment
    pub ack_wait: SignedDuration,
    /// How many messages of a consumer, brought to any of its copies, may be not
    /// done at once ([`MaxAckPending`]): at it the server sends nothing new, of any
    /// stream ([when the window is full](crate#when-the-window-is-full)). It is
    /// to be more than the events that wait behind failed ones at any time, for they
    /// all have a place in it. 100,000 by default.
    ///
    /// [`MaxAckPending`]: https://docs.nats.io/nats-concepts/jetstream/consumers
    pub window: usize,
    /// How many of the consumer's messages one copy holds unanswered at most
    /// ([`Prefetch`]), 256 by default. The [`window`](Settings::window) is of all copies
    /// together, and of what waits at the server for its next delivery as well.
    pub prefetch: Prefetch,
    /// How often a message may be brought before the server drops it for this
    /// consumer ([`MaxDeliver`]), telling none of the copies; `-1` for no limit, the
    /// default. The event of a message that is dropped is not handled, and waits for the
    /// next of its stream. **A limit drops events that nothing is wrong with.** Every
    /// delivery counts, and not only a try of an event that fails: each time one is
    /// brought that waits behind a failed event, whose stream is suspended or whose
    /// handler's store or target is away, or that came to an older copy which does not
    /// read it. In an outage that is once in each of the hub's pauses. The server has
    /// no dead letter queue to put such a message on.
    ///
    /// [`MaxDeliver`]: https://docs.nats.io/nats-concepts/jetstream/consumers
    pub max_deliver: i64,
    /// How long the server keeps a consumer nobody asks for messages
    /// ([`InactiveThreshold`]): a component that is never started again leaves none
    /// for ever. One that is attached is asked all the time, however quiet its
    /// streams are. By default as long as [`max_age`](Settings::max_age)'s: a
    /// consumer made anew after that begins with all the stream holds, which
    /// is what the old one had yet to bring. Zero for ever.
    ///
    /// [`InactiveThreshold`]: https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md
    pub idle: SignedDuration,
    /// The stream's size limit in bytes, `-1` for none: at it, a publish is
    /// refused (the event stays committed, read from the store as a
    /// failed publish's is: [`Publish`]). None by default: what [`max_age`](Settings::max_age)
    /// keeps depends on how much is published, and the server's own limit of what
    /// JetStream stores holds.
    pub max_bytes: i64,
    /// The stream's limit in messages, `-1` for none: at it, a publish is
    /// refused.
    pub max_messages: i64,
    /// How long a message is kept, zero for ever: older ones are removed,
    /// read by a consumer or not, and nothing says so ([what a handler can
    /// miss](crate#what-a-handler-can-miss)). Seven days by default: the stream is
    /// the live feed, not the log.
    pub max_age: SignedDuration,
    /// How many servers of a cluster keep each message (at most 5). 1 by
    /// default, with which an event the server said it stored can be gone: it
    /// answers before the message is on the disk, which it [syncs every two
    /// minutes][sync], so a machine that loses its power loses what came since;
    /// and with [`StorageType::Memory`] a restart loses all. The
    /// publisher sends none of them again: their entries went as it answered. More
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
            window: 100_000,
            prefetch: Prefetch::default(),
            max_deliver: -1,
            idle: MAX_AGE,
            max_bytes: -1,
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

/// The feed of each handler ([`NatsTransport::feed`]), its consumer named as it is.
impl Feeds for NatsTransport {
    fn is_a_broker(&self) -> bool {
        true
    }

    fn open<'a>(
        &'a self,
        component: &'a str,
        scope: &'a Scope,
        time: Arc<dyn Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, Report>> {
        Box::pin(async move {
            let opened = self.feed(component, scope, time).await;
            (opened.map(AnyFeed::new)).map_err(|error| Report::of(&error))
        })
    }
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
    /// `scope`'s streams: what [`Hub::attach`] takes. The name is the
    /// component's alone, of letters, digits, `-` and `_`: its copies all open the
    /// same one, and the server [splits its
    /// messages](https://docs.nats.io/learn/jetstream/worker-pool) between them. Two
    /// names would each be brought every event. `time` is what the feed waits on to
    /// tell the server that its messages are worked on ([`Feed::keep`]).
    ///
    /// [`Feed::keep`]: angzarr_bus::event_hub::Feed::keep
    ///
    /// Where the server has no such consumer, one is made that begins with
    /// everything the stream still holds; the handler's positions drop what it
    /// has handled. Where it has, the consumer keeps its place and is brought
    /// to the settings ([`Settings`], and `scope`). What it does not bring, being before
    /// that place, is read from the store when its stream next has an event, as any gap
    /// is: a message dropped at a limit the consumer had, or one of an aggregate that is
    /// new in `scope`.
    ///
    /// **In a rollout the last to call this says what the consumer brings, to all
    /// copies.** An old copy that opens its feed again after a new one did narrows it to
    /// its own `scope`. What is published for the new aggregate from then on, until a new
    /// copy opens its feed again, is brought to none: it waits for its stream's next event
    /// after that, or for a backfill. So once the last old copy is gone, a new one opens
    /// its feed again, if an old one did meanwhile.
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
    pub async fn feed(
        &self,
        consumer: &str,
        scope: &Scope,
        time: Arc<dyn Time>,
    ) -> Result<DurableFeed, NatsError> {
        let failed = |error: &dyn std::fmt::Display| NatsError::Consumer {
            subscription: consumer.to_string(),
            ext_err_txt: error.to_string(),
        };
        let stream = &self.settings.stream;
        let config = self.durable(consumer, scope);
        let opened = self.context.create_consumer_on_stream(config, stream).await;
        let opened: jetstream::consumer::PullConsumer = opened.map_err(|error| failed(&error))?;
        // As the server has it: it puts its own in place of none.
        let ack_wait = opened.cached_info().config.ack_wait;
        let (prefetch, statistics) = (self.settings.prefetch, self.context.client().statistics());
        let pulls = Pulls::of(opened, prefetch, statistics, Arc::clone(&time));
        Ok(DurableFeed {
            consumer: consumer.to_string(),
            prefix: self.settings.prefix.clone(),
            stream: stream.clone(),
            pulls: tokio::sync::Mutex::new(pulls),
            held: Arc::default(),
            // Two may be late, or lost, before the third says it.
            every: ack_wait / 3,
            time,
        })
    }

    /// Remove the durable consumer named `consumer`, which will not be opened
    /// again: its component is no more, in any copy. One that is not there is removed already.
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
            max_deliver: self.settings.max_deliver,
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
    /// One that is larger than the server's `max_payload` is announced, under the
    /// same id ([an event that is too large](crate#an-event-that-is-too-large)).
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
        let place = taken();
        for page in pages {
            let sequence = page.plain_sequence();
            let unreached = |ext_err_txt: String| NatsError::Unreached {
                subject: subject.clone(),
                sequence,
                ext_err_txt,
            };
            let refused = |ext_err_txt: String| NatsError::Publish {
                subject: subject.clone(),
                sequence,
                ext_err_txt,
            };
            let failed = |error: PublishError| match error.kind() {
                PublishErrorKind::StreamNotFound
                | PublishErrorKind::TimedOut
                | PublishErrorKind::BrokenPipe => unreached(error.to_string()),
                _ if is_full(&error) => NatsError::Full {
                    subject: subject.clone(),
                    sequence,
                    ext_err_txt: error.to_string(),
                },
                _ => refused(error.to_string()),
            };
            let connection = self.context.client().connection_state();
            if connection != State::Connected {
                return Err(unreached(connection.to_string()));
            }
            let mut headers = trace::headers(place.as_deref());
            let format = format::of(page).parse::<HeaderValue>();
            let format = format.map_err(|error| refused(error.to_string()))?;
            headers.insert(format::HEADER, format);
            let sent = match self.sent(&subject, page, headers.clone()).await {
                Err(error) if error.kind() == PublishErrorKind::MaxPayloadExceeded => {
                    self.sent(&subject, &page.announced(), headers).await
                }
                sent => sent,
            };
            let stored = sent.map_err(failed)?;
            stored.await.map_err(failed)?;
        }
        Ok(())
    }
}

/// Whether the server had no room for the message, by its own code ([what a publish that
/// failed says](crate#an-event-that-the-server-does-not-take)).
fn is_full(error: &PublishError) -> bool {
    let told = std::error::Error::source(error).and_then(|told| told.downcast_ref());
    told.is_some_and(|told: &jetstream::Error| {
        matches!(
            told.error_code(),
            ErrorCode::STREAM_STORE_FAILED
                | ErrorCode::ACCOUNT_RESOURCES_EXCEEDED
                | ErrorCode::INSUFFICIENT_RESOURCES
                | ErrorCode::STREAM_TOO_MANY_REQUESTS
        )
    })
}

impl NatsTransport {
    /// `page` on its way to `subject`, `headers` beside it. The client compares its size, headers
    /// included, with what the server takes, before it sends anything.
    async fn sent(
        &self,
        subject: &str,
        page: &EventPage,
        headers: HeaderMap,
    ) -> Result<PublishAckFuture, PublishError> {
        let outgoing = PublishMessage::build()
            .headers(headers)
            .payload(page.encode_to_vec().into())
            .message_id(subject::message_id(subject, page.plain_sequence()));
        let sent = self.context.send_publish(subject.to_string(), outgoing);
        sent.await
    }
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
