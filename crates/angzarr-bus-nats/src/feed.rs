//! One subscription's session on JetStream: an ephemeral pull consumer,
//! created when the feed opens and deleted when it closes, so nothing on
//! the server outlives the session that relies on it.
//!
//! The consumer cannot keep one delivery of a stream in flight, nor hold a
//! stream back behind its held delivery: JetStream bounds what is unacked
//! per consumer, not per subject. So the feed holds back, unacked, what it
//! must not deliver yet ("parked"): a stream's next message while one of it
//! is out, and every message of a stream whose held delivery has not come
//! back. A parked message is delivered once its stream is free; one at or
//! below a sequence that was settled is dropped (acked if that settlement
//! was handled or dead-lettered, so it is not sent again; let go unacked if
//! it was held, so the nak's redelivery is not cancelled).

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::{Mutex, MutexGuard, PoisonError};

use angzarr_bus::{Body, CreditGate, Delivery, Feed, OrderingKey, Settle};
use angzarr_proto::v1::EventPage;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::{self, AckKind};
use futures_util::StreamExt;
use prost::Message as _;
use tokio::sync::Notify;

use crate::{subject, NatsError, NatsTransport};

/// A delivery's handle: the JetStream message it came in, settled through
/// its reply subject.
#[derive(Clone, Debug)]
pub struct NatsToken {
    message: jetstream::Message,
    key: OrderingKey,
    sequence: u64,
}

/// One subscription's deliveries from JetStream. See the module.
pub struct NatsFeed<'t> {
    pub(crate) transport: &'t NatsTransport,
    pub(crate) subscription: String,
    /// The consumer's name, server-given.
    pub(crate) consumer: String,
    pub(crate) messages: tokio::sync::Mutex<pull::Stream>,
    pub(crate) state: Mutex<State>,
    /// Notified at each settlement: a parked message may be free.
    pub(crate) settled: Notify,
}

/// What the feed holds of its session.
pub(crate) struct State {
    pub(crate) gate: CreditGate,
    /// Below a stream's mark, a message is covered: acked, never delivered.
    pub(crate) marks: BTreeMap<OrderingKey, u64>,
    /// A stream whose delivery at this sequence was settled held: nothing of
    /// it is delivered until that sequence comes back.
    pub(crate) held: BTreeMap<OrderingKey, u64>,
    pub(crate) parked: BTreeMap<OrderingKey, BTreeMap<u64, Parked>>,
}

/// A message held back unacked, read already.
pub(crate) struct Parked {
    message: jetstream::Message,
    delivery: Delivery,
}

type Taken = (NatsToken, Box<Delivery>);

impl State {
    /// `parked` handed out if its stream is free, else parked.
    fn admit(&mut self, parked: Parked) -> Option<Taken> {
        let key = parked.delivery.key.clone();
        let sequence = parked.delivery.sequence;
        if self.held.get(&key) == Some(&sequence) {
            self.held.remove(&key);
        }
        if self.held.contains_key(&key) || !self.gate.admits(&key) {
            let at = self.parked.entry(key).or_default();
            at.insert(sequence, parked);
            return None;
        }
        Some(self.take(parked))
    }

    fn take(&mut self, parked: Parked) -> Taken {
        let key = parked.delivery.key.clone();
        self.gate.take(&key);
        let token = NatsToken {
            message: parked.message,
            key,
            sequence: parked.delivery.sequence,
        };
        (token, Box::new(parked.delivery))
    }

    /// The first parked message whose stream is now free, handed out.
    fn unpark(&mut self) -> Option<Taken> {
        let free = (self.parked.keys())
            .find(|key| !self.held.contains_key(*key) && self.gate.admits(key))?
            .clone();
        let at = self.parked.get_mut(&free)?;
        let (_, parked) = at.pop_first()?;
        if at.is_empty() {
            self.parked.remove(&free);
        }
        Some(self.take(parked))
    }

    /// `token`'s delivery settled as `settle`: its credit back, its stream
    /// held or its mark moved, and what is parked at or below it dropped.
    /// The dropped messages to ack.
    fn settled(&mut self, token: &NatsToken, settle: Settle) -> Vec<jetstream::Message> {
        let (key, sequence) = (&token.key, token.sequence);
        self.gate.release(key);
        let covered = !matches!(settle, Settle::Held { .. });
        match covered {
            true => {
                let mark = self.marks.entry(key.clone()).or_default();
                *mark = (*mark).max(sequence + 1);
            }
            false => {
                self.held.insert(key.clone(), sequence);
            }
        }
        let Some(at) = self.parked.get_mut(key) else {
            return Vec::new();
        };
        let above = at.split_off(&(sequence + 1));
        let dropped = std::mem::replace(at, above);
        if at.is_empty() {
            self.parked.remove(key);
        }
        match covered {
            true => dropped.into_values().map(|parked| parked.message).collect(),
            false => Vec::new(),
        }
    }

    /// Whether `sequence` of `key` is below its mark.
    fn covered(&self, key: &OrderingKey, sequence: u64) -> bool {
        self.marks.get(key).is_some_and(|mark| sequence < *mark)
    }
}

/// What a message read off the consumer is.
enum Read {
    /// A delivery of ours.
    Ours(Parked),
    /// Not one this adapter publishes: its payload is no event page (the
    /// decode's text) or its subject is not one of this adapter's (empty).
    Foreign(jetstream::Message, String),
}

impl NatsFeed<'_> {
    fn lock(&self) -> MutexGuard<'_, State> {
        // Nothing panics under the lock with the state half-changed.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn pull_failed(&self, ext_err_txt: String) -> NatsError {
        NatsError::Pull {
            subscription: self.subscription.clone(),
            ext_err_txt,
        }
    }

    fn settle_failed(&self, error: impl std::fmt::Display) -> NatsError {
        NatsError::Settle {
            subscription: self.subscription.clone(),
            ext_err_txt: error.to_string(),
        }
    }

    /// The next message off the consumer.
    async fn pulled(&self) -> Result<jetstream::Message, NatsError> {
        let mut messages = self.messages.lock().await;
        match messages.next().await {
            Some(Ok(message)) => Ok(message),
            Some(Err(error)) => Err(self.pull_failed(error.to_string())),
            None => Err(self.pull_failed("the consumer's messages ended".to_string())),
        }
    }

    fn read(&self, message: jetstream::Message) -> Read {
        let prefix = &self.transport.settings.prefix;
        let stream = subject::stream(prefix, &message.subject);
        let page = match EventPage::decode(message.payload.clone()) {
            Ok(page) => page,
            Err(error) => return Read::Foreign(message, error.to_string()),
        };
        let Some(stream) = stream else {
            return Read::Foreign(message, String::new());
        };
        let sequence = page.plain_sequence();
        // In memory: decoded here, inside the port, once for every feed.
        let page = self.transport.decode.page(&stream, page);
        let delivery = Delivery {
            key: OrderingKey::of(&stream),
            sequence,
            attempt: None,
            stream,
            body: Body::Event(Box::new(page)),
        };
        Read::Ours(Parked { message, delivery })
    }

    /// `message`, one it cannot read (`ext_err_txt` the decode's text,
    /// empty for a subject not this adapter's), terminated: logged at warn
    /// under [`crate::TERMINATED`].
    fn terminated(&self, message: &jetstream::Message, ext_err_txt: &str) {
        tracing::warn!(
            target: crate::TERMINATED,
            subject = %message.subject,
            stream = %self.transport.settings.stream,
            ext_err_txt = %ext_err_txt,
            "a message the feed cannot read terminated",
        );
    }

    /// Ack `message`, one the bus is not to be handed.
    async fn dismiss(&self, message: &jetstream::Message, kind: AckKind) -> Result<(), NatsError> {
        message
            .ack_with(kind)
            .await
            .map_err(|error| self.settle_failed(error))
    }
}

impl Feed for NatsFeed<'_> {
    type Token = NatsToken;
    type Error = NatsError;

    /// A parked message whose stream is free, else the next message off the
    /// consumer that is neither covered by its stream's mark nor parked.
    /// Woken by a settlement while it waits. Cancel-safe: a message read is
    /// parked or handed out before the next await.
    async fn next(&self) -> Result<Taken, NatsError> {
        loop {
            let mut settled = pin!(self.settled.notified());
            settled.as_mut().enable();
            if let Some(taken) = self.lock().unpark() {
                return Ok(taken);
            }
            let message = tokio::select! {
                biased;
                () = settled => continue,
                message = self.pulled() => message?,
            };
            let parked = match self.read(message) {
                Read::Ours(parked) => parked,
                // Not an event this adapter published: the store, never the
                // broker, is where events are, so it is terminated, not
                // handed to the bus.
                Read::Foreign(message, ext_err_txt) => {
                    self.terminated(&message, &ext_err_txt);
                    self.dismiss(&message, AckKind::Term).await?;
                    continue;
                }
            };
            let (key, sequence) = (&parked.delivery.key, parked.delivery.sequence);
            if self.lock().covered(key, sequence) {
                self.dismiss(&parked.message, AckKind::Ack).await?;
                continue;
            }
            if let Some(taken) = self.lock().admit(parked) {
                return Ok(taken);
            }
        }
    }

    /// Ack (handled), nak with its delay (held) or term (dead-lettered).
    async fn settle(&self, token: NatsToken, settle: Settle) -> Result<(), NatsError> {
        let covered = self.lock().settled(&token, settle);
        self.settled.notify_waiters();
        let kind = match settle {
            Settle::Handled => AckKind::Ack,
            Settle::Held { after } => AckKind::Nak(after),
            Settle::DeadLettered => AckKind::Term,
        };
        self.dismiss(&token.message, kind).await?;
        for message in covered {
            self.dismiss(&message, AckKind::Ack).await?;
        }
        Ok(())
    }

    /// Delete the session's consumer: what it left unacked is the next
    /// session's to deliver, from the marks.
    async fn close(self) -> Result<(), NatsError> {
        let transport = self.transport;
        let context = &transport.context;
        let deleted = context
            .delete_consumer_from_stream(&self.consumer, &transport.settings.stream)
            .await;
        deleted.map(drop).map_err(|error| NatsError::Close {
            subscription: self.subscription,
            ext_err_txt: error.to_string(),
        })
    }
}
