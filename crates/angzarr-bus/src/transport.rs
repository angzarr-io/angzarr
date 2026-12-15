//! The transport: what carries a subscription's deliveries to a bus, and
//! takes each one's settlement back. A broker (Kafka, AMQP, JetStream), the
//! coordinator's message bus, or the event store itself
//! ([`StoreTransport`](crate::StoreTransport)).
//!
//! **One push contract.** A [`Transport`] runs a subscription's deliveries
//! into a [`Sink`] (the bus): each [`Sink::deliver`] call is one delivery,
//! and the [`Settle`] it answers IS the acknowledgement (request and
//! response, no separate handle). At most the subscription's instances are
//! in calls at once, and one of a stream; a call may wait (its delivery
//! stays unsettled, counting against the credit) until its turn in its
//! stream is handled. Push-shaped brokers (AMQP `basic_consume`, a NATS
//! push consumer) implement it directly, and start only once attached to
//! a live sink.
//!
//! **No idle.** A transport never says it is caught up: no broker can
//! (a RabbitMQ push consumer is given no empty signal, a Kafka `poll`
//! returns nothing and says no more, SQS counts are eventually
//! consistent), so the contract carries no such signal and a bus may not
//! wait on one. What every broker can do is stop consuming and leave
//! cleanly, which is the one way a run ends: see [`Transport::run`].
//! Deliveries may repeat (at least once: a duplicate is answered by the
//! bus, never handed again), and only a stream's own deliveries are in
//! order: nothing orders two streams.
//!
//! **Pull, pumped.** A pull-shaped source (JetStream pull, SQS, Kafka's
//! `poll`, the event store) implements [`PullTransport`] and its [`Feed`]
//! (`next` then `settle(token, ..)`, `close` at the end), and is served by
//! [`Pumped`], which asks for a delivery only when a slot is free and
//! settles each by its call's answer: no event-carrying queue in front of
//! the handlers. The pump's slots set the broker's window (prefetch,
//! `MaxAckPending` at least as many). A feed is opened per serve, so a token
//! from an earlier serve (its epoch) can never be settled through a later
//! one.
//!
//! **Settling is the broker's retry.** The bus answers each delivery with a
//! [`Settle`]; the transport maps it onto its broker's own mechanism, and
//! the bus never retries for the broker nor counts what the broker counts. A
//! `Held` is a handler's failure and nothing else: the bus retries its own
//! problems in place (a read of the store that fails), with the delivery
//! unsettled, within the broker's declared [`Transport::ack_wait`]. A
//! delivery waiting for its stream's turn is unsettled too, and the
//! transport's credit (prefetch, `MaxAckPending`, `max.poll.records`, the
//! receive batch) bounds how many: the bus never hands one back to make
//! room.
//!
//! **Attached, and from where.** A run says once that it is attached
//! ([`Sink::attached`]), before its first delivery: from then on every event
//! published is delivered. A stream with no mark in the [`Opening`] starts
//! at its beginning, or, opened [`Start::Now`], at what follows the attach,
//! the caller reading what came before from the store: a broker's
//! retention never bounds what a subscription reaches.
//!
//! **Publishing.** [`Publish`] is the other side: what puts committed events
//! on the feed, one message per stored sequence under its stream's
//! [`OrderingKey`]. It is a seam: the coordinator drives it right after its
//! commit, and a database's write log can drive it without the port
//! changing.
//!
//! A transport delivers; the bus decides. Positions, ordering, dedup and
//! the reading of predecessors are the bus's ([`Hub`](crate::Hub)), so a
//! transport needs to keep nothing but its own cursor, and every
//! transport gives the same guarantees above it.

use std::future::Future;
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::{Cover, EventPage};

use super::{Credit, Scope, Stop};

/// The key a stream's deliveries are ordered and partitioned by, derived
/// from the stream alone (aggregate, edition, root), never chosen by a
/// producer: Kafka's partition key, an AMQP consistent-hash routing key, a
/// JetStream subject token, an SQS message group.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrderingKey(String);

impl OrderingKey {
    /// `stream`'s key: `aggregate/edition/root`, the root as lowercase hex
    /// and main's edition empty.
    pub fn of(stream: &Cover) -> OrderingKey {
        let edition = stream.edition.as_deref().unwrap_or_default();
        let root = stream.root.as_ref().map(|root| &root.value[..]);
        let hex: String = (root.unwrap_or_default().iter())
            .map(|byte| format!("{byte:02x}"))
            .collect();
        OrderingKey(format!("{}/{edition}/{hex}", stream.aggregate))
    }

    /// As text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What a delivery carries of its event.
#[derive(Clone, Debug, PartialEq)]
pub enum Body {
    /// The event itself.
    Event(Box<EventPage>),
    /// A reference: the delivery's stream and sequence, resolved by reading
    /// the event store there (a claim check, or a notification).
    Reference,
}

/// One delivery of a subscription: everything the bus needs to place it.
/// Its transport's handle (a Kafka offset, an AMQP delivery tag, a
/// JetStream reply subject) is the transport's own, kept beside the call.
#[derive(Clone, Debug, PartialEq)]
pub struct Delivery {
    /// The stream.
    pub stream: Cover,
    /// The event's sequence on it.
    pub sequence: u64,
    /// How many times it was delivered before, when the transport counts
    /// them (a broker's own count: JetStream's, SQS's
    /// `ApproximateReceiveCount`): then it is authoritative. `None`: the
    /// transport keeps no count, and the bus counts in memory.
    pub attempt: Option<u32>,
    /// Its stream's ordering key ([`OrderingKey::of`]).
    pub key: OrderingKey,
    /// The event, or a reference to it.
    pub body: Body,
}

/// How a delivery is settled: every delivery is, once, after its handler
/// answered (there is no fire-and-forget path).
///
/// **A transport maps each settlement onto its broker's own mechanism.** The
/// bus reports only what happened to the delivery, and the retry and the
/// dead-lettering are the broker's. The bus keeps what is not the broker's
/// to keep (the position, and the letter of a failure it dead-letters), and
/// retries its own problems (a store that cannot be read) in place, so
/// **a `Held` or a `DeadLettered` is a handler's failure** (or a miss: a
/// predecessor the authoritative store lacks, which is a loss), not the bus's
/// own trouble: a transport may count every one against its broker's
/// delivery limit. The one exception is a bus whose patience is spent: past
/// a share of the declared [`Transport::ack_wait`] the broker would
/// redeliver anyway, so the bus lets the delivery go `Held` and reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Settle {
    /// Handled, or answered without its handler (already covered): dequeue
    /// it. Kafka commits up to it
    /// ([`KafkaConsumer`](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)),
    /// RabbitMQ `basic.ack`
    /// ([confirms](https://www.rabbitmq.com/docs/confirms)), JetStream `ack`
    /// ([acknowledgment](https://docs.nats.io/learn/jetstream/acknowledgment)),
    /// SQS `DeleteMessage`.
    Handled,
    /// The handler failed, and the failure is worth retrying: deliver it
    /// again after `after`, its attempt one more. The bus always gives
    /// `Some`, and never less than
    /// [`RetryPolicy::MIN_DELAY`](crate::RetryPolicy::MIN_DELAY): a hold
    /// that comes back at once is a busy loop at the broker's speed. A
    /// transport:
    ///
    /// - redelivers it **no earlier than `after`**, and as soon after as its
    ///   broker's granularity allows (a broker that counts in whole seconds
    ///   rounds up, never down);
    /// - raises the attempt by **exactly one** (where the broker counts, its
    ///   own count is [`Delivery::attempt`]); the bus, not the broker, decides
    ///   when the last attempt is, and answers [`Settle::DeadLettered`] then,
    ///   so a broker-side limit must be set above the retry policy's cap;
    /// - keeps no order across the retry (the bus orders from the store).
    ///
    /// JetStream: `nak` with the delay, `MaxDeliver` the limit
    /// ([acknowledgment](https://docs.nats.io/learn/jetstream/acknowledgment)).
    /// RabbitMQ quorum queues: `basic.nack` with requeue, `delivery-limit`
    /// the limit, a delay exchange or a TTL queue dead-lettering back for the
    /// delay ([quorum queues](https://www.rabbitmq.com/docs/quorum-queues),
    /// [DLX](https://www.rabbitmq.com/docs/dlx)). SQS: `ChangeMessageVisibility`
    /// to the delay, `maxReceiveCount` of the redrive policy the limit
    /// ([visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html),
    /// [dead-letter queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)).
    /// Kafka and RabbitMQ Streams, which have no per-message nack: publish
    /// to the retry topic or stream of its delay band, keyed by its ordering
    /// key, then commit or ack the source, and consume it again once due,
    /// the attempt carried in the record.
    ///
    /// `None` is for a transport that asks nothing of a delay: the bus never
    /// sends it.
    Held {
        /// How long to hold it first.
        after: Option<Duration>,
    },
    /// The handler failed for good (a bug, or the last attempt), or a
    /// predecessor is lost, and the bus has kept the letter: dequeue it,
    /// never redeliver it. A transport that has a dead-letter mechanism of
    /// its own may use it for the dequeue (RabbitMQ `basic.reject` without
    /// requeue to a dead-letter exchange; a Kafka dead-letter topic); the
    /// bus's letter is the record all the same. JetStream `term`
    /// ([acknowledgment](https://docs.nats.io/learn/jetstream/acknowledgment)),
    /// SQS `DeleteMessage`, Kafka commit, RabbitMQ `basic.ack`.
    DeadLettered,
}

/// The subscription a feed is opened for.
#[derive(Clone, Copy, Debug)]
pub struct Opening<'a> {
    /// Its name: its consumer group, queue or durable consumer.
    pub name: &'a str,
    /// Its streams.
    pub scope: &'a Scope,
    /// What it may have unsettled: at most `instances` deliveries, and one
    /// of a stream (Kafka's `max.poll.records` and pause, AMQP's prefetch,
    /// JetStream's `max_ack_pending`).
    pub credit: Credit,
    /// Where to start each stream: the mark its tracker holds on it (every
    /// sequence below it handled), read by the bus from the subscription's
    /// tracker ([`Positions::marks`](crate::Positions::marks)) before the
    /// run, wherever that tracker keeps them. A stream not listed starts at
    /// the beginning. Marks are per stream, an edition's apart from main's,
    /// and each stream is listed at most once. A transport whose broker
    /// keeps a cursor of its own may start a stream past its mark, never
    /// below it.
    /// A purged stream starts at its mark too: the tombstone stands at the
    /// next sequence, and is the next delivery.
    pub marks: &'a [(Cover, u64)],
    /// Where a stream [`Opening::marks`] does not list starts.
    pub unmarked: Start,
}

/// Where a stream an [`Opening`] holds no mark for starts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Start {
    /// At its first event: all of it is delivered.
    #[default]
    Beginning,
    /// At what is committed once the transport is attached
    /// ([`Sink::attached`]): what came before is not delivered, and the
    /// caller reads it from the store (catch-up), so a broker's retention
    /// never bounds what a subscription can reach. A stream committed to
    /// first after the attach starts at its first event. JetStream: deliver
    /// policy `new`; Kafka: the latest offsets; RabbitMQ and SQS: a queue
    /// bound now; the store's own transport: each stream's head as the
    /// feed opens.
    Now,
}

/// What a transport delivers into: one subscription of a bus.
pub trait Sink: MaybeSend + MaybeSync {
    /// One delivery: its settlement, once its turn in its stream has been
    /// handled. The call may wait; its delivery stays unsettled meanwhile.
    fn deliver(&self, delivery: Delivery) -> impl Future<Output = Settle> + MaybeSend + '_;

    /// The transport is attached: every event published from this call on
    /// is delivered by this run (at least once, as the run's contract
    /// says). Called once per run, before its first delivery; not at all by
    /// a run that ends before it attaches (a stop already fired). A caller
    /// that opened at [`Start::Now`] catches up from the store only after
    /// it, so nothing falls between what the store held and the live feed.
    /// JetStream: the consumer created; Kafka: partitions assigned;
    /// RabbitMQ: `basic.consume-ok`; a pull transport: its feed opened
    /// ([`Pumped`](crate::Pumped) calls it).
    fn attached(&self) {}
}

/// The publish side: what puts committed events on the live feed a
/// [`Transport`] delivers. Whatever triggers a publish is the caller's and
/// not the port's: the coordinator, right after its commit; a database's
/// write log (a change feed) can drive the same call. A commit is in the
/// store before it is published, so a publish that fails, or never
/// happens (a crash between the two), loses nothing: a subscription
/// reaches it from the store when a later event of its stream reveals the
/// gap, or at its next serve's catch-up. A stream's last event waits until
/// then.
pub trait Publish: MaybeSend + MaybeSync {
    /// Why it failed.
    type Error;

    /// Publish `pages`, committed on `stream`, in their order: one message
    /// per stored sequence, keyed by [`OrderingKey::of`]`(stream)`.
    /// Resolves once the broker holds every one. Publishing a page again is
    /// harmless: the bus drops what its marks cover, and an adapter may
    /// drop it first by its broker's own dedup. A broker that will not take
    /// it (at its limits) answers an error rather than discarding what a
    /// subscription has not taken.
    fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [EventPage],
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend + 'a;
}

/// A transport: runs one subscription's deliveries into a sink.
pub trait Transport: MaybeSend + MaybeSync {
    /// Why it failed.
    type Error;

    /// How long a delivery may stay unsettled before the broker redelivers
    /// it on its own: JetStream's `AckWait` (30 s by default,
    /// <https://docs.nats.io/learn/jetstream/acknowledgment>), an SQS queue's
    /// visibility timeout (30 s by default,
    /// <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html>),
    /// a RabbitMQ consumer's delivery acknowledgement timeout (30 minutes by
    /// default, <https://www.rabbitmq.com/docs/consumers>). The bus retries
    /// its own problems (a store that cannot be read) in place within a part
    /// of it ([`Patience`](crate::Patience)), then lets the delivery go held.
    /// `None`: nothing redelivers an unsettled delivery (the store's own
    /// transport, Kafka's consumer while it keeps polling), so the bus
    /// retries until stopped.
    fn ack_wait(&self) -> Option<Duration> {
        None
    }

    /// Deliver `opening`'s events into `sink` until `stop` fires, or an
    /// error: at most `opening.credit.instances()` calls of
    /// [`Sink::deliver`] at once, and one of a stream, each settled by its
    /// answer before its slot is used again.
    ///
    /// **When `stop` fires, drain**, in this order: take no new delivery;
    /// let every call in progress finish and settle with the broker as its
    /// answer says (a call is never cut short: the bus has recorded its
    /// position before it answers); close the transport's own resources by
    /// the broker's graceful path (RabbitMQ `basic.cancel`, then close the
    /// channel; Kafka commit, then `close`; JetStream `drain`; SQS stop
    /// polling); then return `Ok`. A stop already fired when `run` is
    /// called delivers nothing. What was delivered and not settled is
    /// delivered again by the next run.
    ///
    /// Dropped, it is a crash, not a stop: nothing is closed, and what was
    /// not settled is delivered again.
    fn run<'a, K: Sink>(
        &'a self,
        opening: Opening<'a>,
        sink: &'a K,
        stop: Stop,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend + 'a;
}

/// A pull-shaped transport: opens a feed per subscription, served through
/// [`Pumped`].
pub trait PullTransport: MaybeSend + MaybeSync {
    /// A delivery's handle.
    type Token: Clone + std::fmt::Debug + MaybeSend + MaybeSync;
    /// Why it failed.
    type Error;
    /// One subscription's deliveries.
    type Feed<'t>: Feed<Token = Self::Token, Error = Self::Error>
    where
        Self: 't;

    /// How long a delivery may stay unsettled before the broker redelivers
    /// it on its own, as [`Transport::ack_wait`] says. `None`, by default.
    fn ack_wait(&self) -> Option<Duration> {
        None
    }

    /// Open `opening`'s feed, delivering each stream from its mark in
    /// [`Opening::marks`] (or past it, where the broker's own cursor is),
    /// and each stream with none as [`Opening::unmarked`] says. Once it
    /// returns, the feed is attached.
    fn open<'t>(
        &'t self,
        opening: Opening<'_>,
    ) -> impl Future<Output = Result<Self::Feed<'t>, Self::Error>> + MaybeSend;
}

/// One subscription's deliveries, within its credit. Its methods are
/// called concurrently: the next delivery is awaited while others are
/// settled.
pub trait Feed: MaybeSend + MaybeSync {
    /// A delivery's handle.
    type Token;
    /// Why it failed.
    type Error;

    /// The next delivery within the credit, and the handle it is settled
    /// by. It waits for one: a feed says nothing when it has none (a broker
    /// has no way to say it is caught up). It is dropped, to stop, while it
    /// waits, so it must lose nothing then: a delivery it was about to
    /// return is delivered again by the next feed.
    fn next(
        &self,
    ) -> impl Future<Output = Result<(Self::Token, Box<Delivery>), Self::Error>> + MaybeSend;

    /// Settle the delivery `token` names.
    fn settle(
        &self,
        token: Self::Token,
        settle: Settle,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;

    /// Close it, gracefully: every delivery taken has been settled and
    /// [`Feed::next`] is not awaited. Commit what is to be committed, cancel
    /// the consumer, release the connection. Called once, when the pump
    /// stops; not called when a feed fails or is dropped (a crash).
    fn close(self) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend
    where
        Self: Sized;
}

/// A timer, the caller's: what a transport that polls polls on.
pub trait Timer: MaybeSend + MaybeSync {
    /// Resolves once `after` has passed since the future was made, not
    /// since it was first polled: the bus starts a wait and may first poll
    /// it much later. The hub's not-before for a held sequence and the
    /// transport's redelivery of it are started side by side for one hold,
    /// and the hub first polls its own when the redelivery arrives; a timer
    /// counting from its first poll would wait a second delay there.
    /// `tokio::time::sleep` counts from when it is made.
    fn after(&self, after: Duration) -> BoxFuture<'_, ()>;
}

#[cfg(test)]
#[path = "transport.test.rs"]
mod tests;
