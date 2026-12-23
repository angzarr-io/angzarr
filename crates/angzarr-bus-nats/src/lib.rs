//! angzarr's NATS JetStream adapter of `angzarr-bus`'s transport port: the
//! live feed ([`PullTransport`], served through
//! [`Pumped`](angzarr_bus::Pumped)) and the publish side ([`Publish`]).
//! Native only: an application wires it in; `angzarr-embedded`'s core does
//! not depend on it, and stays wasm-clean.
//!
//! **Positions are angzarr's, never the broker's.** Each feed is a session:
//! an ephemeral consumer created when it opens and deleted when it closes,
//! starting at the beginning or "now" as the opening says, and dropping
//! (acking) what the opening's marks cover. An ack is sent only after the
//! bus has recorded its position. What the server keeps of a consumer, or
//! of acks, is a cache nothing relies on: a lost session is a rejoin from
//! the marks, with the store's catch-up covering what the feed does not
//! carry.
//!
//! **What JetStream adds, kept here and out of the port:**
//! - one subject per stream, `<prefix>.<aggregate>.<edition>.<root>`
//!   (`subject.rs`), so a subscription filters its aggregates and JetStream keeps
//!   each stream's order;
//! - message-id dedup of a publish repeated within the stream's duplicate
//!   window (`Nats-Msg-Id`, the subject and the sequence); the bus drops
//!   repeats by its marks anyway;
//! - retention that refuses a new publish rather than discarding what a
//!   consumer has not taken (`discard: new`): a full stream fails the
//!   publish, and loses nothing committed, which a subscription reads
//!   from the store when a later event of its stream reveals the gap, or
//!   at its next serve's catch-up.
//!
//! **Bytes stay inside.** The bus hands the adapter pages in memory
//! ([`Page`]) and is handed pages in memory: the adapter encodes each page
//! it publishes, and decodes each it delivers, through the application's
//! codec ([`Codec`]), which the host hands it. On the server a message is
//! the event page's protobuf, its event under its type URL; an event of a
//! type the codec does not know travels as the bytes it came as
//! ([`Page::decoded`]).
//!
//! **What it cannot read.** A message on the feed's subjects that is not
//! an event page, or whose subject this adapter does not write, is
//! terminated, never handed to the bus: the store is where events are, and
//! its stream's next event or the next catch-up reads it from there. Each
//! is logged at warn under [`TERMINATED`], naming its subject (`subject`),
//! the JetStream stream (`stream`) and the decode's text (`ext_err_txt`,
//! empty for a subject not this adapter's).
//!
//! **Settling.** Handled is `ack`, held `nak` with its delay, dead-lettered
//! `term`. Attempts are not reported ([`Delivery::attempt`] is `None`): a
//! session's consumer is new, so JetStream's count would restart with each
//! session, and a message held back in the feed would be counted for a
//! redelivery its handler never saw. The bus counts them.
//!
//! # What a handler can miss
//!
//! The stream keeps a message for [`Settings::max_age`], an hour by default,
//! whether or not every consumer has had it. One that goes first is never told
//! of, and nothing says so: no error, no mark, no log. Its event is in the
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
//! - `async-nats`, NATS's official Rust client (owner ruling 2026-12-09:
//!   JetStream is embedded's bus), on its `jetstream` feature, TLS by
//!   `ring`.
//! - `tokio` (`sync`, `macros`): the feed's lock over the consumer's
//!   messages, its wake at a settlement, and `select!` between them;
//!   async-nats runs on tokio already.
//! - `futures-util`: `StreamExt::next` over the consumer's messages, which
//!   async-nats yields as a `futures` stream.
//! - `prost`: an event page's protobuf bytes, the message payload.
//! - `tracing` (the workspace's): a message on the feed's subjects that it
//!   cannot read is terminated with no caller to answer, so the
//!   termination is a `tracing` event under [`TERMINATED`], for whatever
//!   subscriber the application installs (none, no output).

mod durable;
mod error;
mod feed;
mod subject;

use std::time::Duration;

use std::sync::Arc;

use angzarr_bus::{Codec, DecodeOnce, Opening, Page, Publish, PullTransport, Scope, Start};
use angzarr_proto::v1::Cover;
use async_nats::connection::State;
use async_nats::jetstream::consumer::{pull, AckPolicy, DeliverPolicy};
pub use async_nats::jetstream::stream::StorageType;
use async_nats::jetstream::stream::{self, DiscardPolicy};
use async_nats::jetstream::{self, message::PublishMessage, ErrorCode};
use prost::Message as _;

pub use durable::{DurableFeed, Ticket};
pub use error::NatsError;
pub use feed::{NatsFeed, NatsToken};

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
const MAX_AGE: Duration = Duration::from_secs(60 * 60);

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
    pub ack_wait: Duration,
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
    pub idle: Duration,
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
    pub max_age: Duration,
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
    pub duplicate_window: Duration,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings {
            stream: "ANGZARR".to_string(),
            prefix: "angzarr".to_string(),
            ack_wait: Duration::from_secs(30),
            window: 1000,
            idle: MAX_AGE,
            max_bytes: MAX_BYTES,
            max_messages: -1,
            max_age: MAX_AGE,
            replicas: 1,
            storage: StorageType::File,
            duplicate_window: Duration::ZERO,
        }
    }
}

/// The bus's transport and publish side over one JetStream stream. See the
/// crate.
#[derive(Clone)]
pub struct NatsTransport {
    context: jetstream::Context,
    settings: Settings,
    /// The application's codec, and what it decoded: shared by every feed
    /// (every subscription) and every clone, so an event each subscription
    /// is delivered is decoded once.
    decode: Arc<DecodeOnce<Arc<dyn Codec>>>,
}

/// Its settings: the context and the codec show nothing of use.
impl std::fmt::Debug for NatsTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsTransport")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl NatsTransport {
    /// Over `client`'s JetStream, as `settings` say, each page encoded and
    /// decoded through `codec`, the application's. The stream is made or
    /// brought to them by [`NatsTransport::ensure_stream`].
    pub fn new(
        client: async_nats::Client,
        settings: Settings,
        codec: Arc<dyn Codec>,
    ) -> NatsTransport {
        NatsTransport::with_context(jetstream::new(client), settings, codec)
    }

    /// Over the JetStream `context` the host built (its domain or API
    /// prefix, for a leaf node or an account's JetStream), as `settings`
    /// say, through `codec`.
    pub fn with_context(
        context: jetstream::Context,
        settings: Settings,
        codec: Arc<dyn Codec>,
    ) -> NatsTransport {
        NatsTransport {
            context,
            settings,
            decode: Arc::new(DecodeOnce::new(codec)),
        }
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
            max_age: settings.max_age,
            num_replicas: settings.replicas,
            storage: settings.storage,
            duplicate_window: settings.duplicate_window,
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
            ack_wait: self.settings.ack_wait,
            // At a limit the server drops the message for this consumer, and
            // tells nobody who listens.
            max_deliver: -1,
            max_ack_pending: i64::try_from(self.settings.window).unwrap_or(i64::MAX),
            inactive_threshold: self.settings.idle,
            filter_subjects: aggregates
                .map(|aggregate| subject::of_aggregate(&self.settings.prefix, aggregate))
                .collect(),
            ..pull::Config::default()
        }
    }

    /// The consumer a session of `opening` reads through.
    fn consumer(&self, opening: &Opening<'_>) -> pull::Config {
        let prefix = &self.settings.prefix;
        let filter_subjects = (opening.scope.aggregates().iter())
            .map(|aggregate| subject::of_aggregate(prefix, aggregate))
            .collect();
        let deliver_policy = match opening.unmarked {
            Start::Beginning => DeliverPolicy::All,
            Start::Now => DeliverPolicy::New,
        };
        let window = self.window(opening);
        pull::Config {
            description: Some(opening.name.to_string()),
            deliver_policy,
            ack_policy: AckPolicy::Explicit,
            ack_wait: self.settings.ack_wait,
            // The bus decides the last attempt: the server never stops.
            max_deliver: -1,
            filter_subjects,
            max_ack_pending: i64::try_from(window).unwrap_or(i64::MAX),
            ..pull::Config::default()
        }
    }

    fn window(&self, opening: &Opening<'_>) -> usize {
        (self.settings.window).max(opening.credit.instances().get())
    }

    fn consumer_failed(opening: &Opening<'_>, error: impl std::fmt::Display) -> NatsError {
        NatsError::Consumer {
            subscription: opening.name.to_string(),
            ext_err_txt: error.to_string(),
        }
    }
}

/// Whether `error` says that there is no such consumer.
fn is_gone(error: &stream::ConsumerError) -> bool {
    matches!(error.kind(), stream::ConsumerErrorKind::JetStream(error)
        if error.error_code() == ErrorCode::CONSUMER_NOT_FOUND)
}

impl PullTransport for NatsTransport {
    type Token = NatsToken;
    type Error = NatsError;
    type Feed<'t> = NatsFeed<'t>;

    fn ack_wait(&self) -> Option<Duration> {
        Some(self.settings.ack_wait)
    }

    /// Create the session's consumer and start pulling: once this returns,
    /// whatever is published is delivered (attached).
    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<NatsFeed<'t>, NatsError> {
        let config = self.consumer(&opening);
        let stream = &self.settings.stream;
        let created = self.context.create_consumer_on_stream(config, stream).await;
        let consumer: jetstream::consumer::Consumer<pull::Config> =
            created.map_err(|error| Self::consumer_failed(&opening, error))?;
        let name = consumer.cached_info().name.clone();
        let pulling = consumer
            .stream()
            .max_messages_per_batch(self.window(&opening));
        let messages =
            (pulling.messages().await).map_err(|error| Self::consumer_failed(&opening, error))?;
        let marks = (opening.marks.iter())
            .filter(|(cover, _)| opening.scope.holds(cover))
            .map(|(cover, mark)| (angzarr_bus::OrderingKey::of(cover), *mark))
            .collect();
        Ok(NatsFeed {
            transport: self,
            subscription: opening.name.to_string(),
            consumer: name,
            messages: tokio::sync::Mutex::new(messages),
            state: std::sync::Mutex::new(feed::State {
                gate: angzarr_bus::CreditGate::new(opening.credit),
                marks,
                held: Default::default(),
                parked: Default::default(),
            }),
            settled: tokio::sync::Notify::new(),
        })
    }
}

impl Publish for NatsTransport {
    type Error = NatsError;

    /// Each page (a stored event, never an upcast part) to its stream's
    /// subject, its payload the page encoded through the codec and its
    /// message id the subject and plain sequence. Each is sent once the server
    /// has stored the one before it: sent together, a refused one would be
    /// stored after its successors at the next attempt ([the order
    /// trap](https://docs.nats.io/learn/jetstream/advanced-publishing)).
    /// A page the codec cannot encode is refused before anything is sent.
    ///
    /// While the client is not connected it fails at once. The client would
    /// keep the message to send later, and the caller would wait out the
    /// context's timeout to learn what is known already, with every other
    /// stream waiting for its turn. A server that is connected and does not
    /// answer costs that timeout.
    async fn publish<'a>(&'a self, stream: &'a Cover, pages: &'a [Page]) -> Result<(), NatsError> {
        let subject = subject::of(&self.settings.prefix, stream);
        let failed = |sequence: u64, error: &dyn std::fmt::Display| NatsError::Publish {
            subject: subject.clone(),
            sequence,
            ext_err_txt: error.to_string(),
        };
        let unencodable = |page: &Page| NatsError::Unencodable {
            subject: subject.clone(),
            sequence: page.plain_sequence(),
            type_url: (page.event()).map_or_else(String::new, |event| event.type_url().to_string()),
        };
        let encoded = (pages.iter())
            .map(|page| {
                page.encoded(&**self.decode.codec())
                    .map_err(|_| unencodable(page))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for page in encoded {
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
