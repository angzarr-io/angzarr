//! [`DurableFeed`]: a durable consumer's messages, as the hub is told of them.
//!
//! It moves messages and keeps nothing of them but what each is answered by: no
//! order, no hold, no position and no count. Which stream and sequence a message is
//! of is read from its subject and its id, so one whose body does not decode still
//! says which event it is a copy of.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{Answer, Brought, Feed, Notice, Prefetch, StreamKey, Unreadable};
use angzarr_bus::{format, Time};
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::EventPage;
use async_nats::jetstream::{self, message::Acker, AckKind};
use async_nats::HeaderValue;
use prost::Message as _;
use tokio::sync::Notify;

use crate::pulls::Pulls;
use crate::{subject, trace, NatsError};

/// The messages of a durable consumer: what tells a hub of another process's
/// events ([`Hub::attach`](angzarr_bus::event_hub::Hub::attach)). Opened by
/// [`NatsTransport::feed`](crate::NatsTransport::feed).
///
/// It goes on by itself when the client's connection is lost and made again.
/// It fails when the consumer is gone (removed, or expired while the server
/// was out of reach) or the server does not answer for it; the host then opens
/// another, which makes the consumer again.
pub struct DurableFeed {
    pub(crate) consumer: String,
    /// The subjects' first token.
    pub(crate) prefix: String,
    /// The JetStream stream.
    pub(crate) stream: String,
    pub(crate) pulls: tokio::sync::Mutex<Pulls>,
    pub(crate) held: Arc<Held>,
    /// How often the server is told that what is held is worked on: well within its
    /// ack wait.
    pub(crate) every: Duration,
    pub(crate) time: Arc<dyn Time>,
}

/// The deliveries that the hub has not answered yet.
#[derive(Default)]
pub(crate) struct Held {
    deliveries: Mutex<Deliveries>,
    /// Told of each that is held no more.
    freed: Notify,
}

#[derive(Default)]
struct Deliveries {
    /// How many there have been: each its number.
    count: u64,
    unanswered: HashMap<u64, Arc<Acker>>,
}

impl Held {
    fn lock(&self) -> std::sync::MutexGuard<'_, Deliveries> {
        self.deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// For how many more there is room, once there is any.
    pub(crate) async fn room(&self, prefetch: Prefetch) -> usize {
        loop {
            let held = self.lock().unanswered.len();
            match prefetch.0.get().saturating_sub(held) {
                0 => self.freed.notified().await,
                room => return room,
            }
        }
    }

    fn ticket(self: &Arc<Self>, acker: Acker) -> Ticket {
        let mut held = self.lock();
        held.count += 1;
        let (number, acker) = (held.count, Arc::new(acker));
        held.unanswered.insert(number, Arc::clone(&acker));
        Ticket {
            number,
            acker,
            held: Arc::clone(self),
        }
    }

    fn numbers(&self) -> Vec<u64> {
        self.lock().unanswered.keys().copied().collect()
    }

    fn get(&self, number: u64) -> Option<Arc<Acker>> {
        self.lock().unanswered.get(&number).cloned()
    }
}

/// What one delivery is answered by. It holds nothing of the message. Until it is
/// answered or dropped the server is kept from giving the message to another copy.
pub struct Ticket {
    number: u64,
    acker: Arc<Acker>,
    held: Arc<Held>,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.held.lock().unanswered.remove(&self.number);
        self.held.freed.notify_one();
    }
}

impl DurableFeed {
    async fn pulled(&self) -> Result<jetstream::Message, NatsError> {
        let mut pulls = self.pulls.lock().await;
        let pulled = pulls.next(&self.held).await;
        pulled.map_err(|ext_err_txt| NatsError::Pull {
            subscription: self.consumer.clone(),
            ext_err_txt,
        })
    }

    /// `kind` said of a delivery. It is handed to the client, and nothing says that
    /// the server has it: a lost one has the message sent again.
    async fn say(&self, acker: &Acker, kind: AckKind) -> Result<(), NatsError> {
        let said = acker.ack_with(kind).await;
        said.map_err(|error| NatsError::Settle {
            subscription: self.consumer.clone(),
            ext_err_txt: error.to_string(),
        })
    }
}

impl Feed for DurableFeed {
    type Ticket = Ticket;
    type Error = NatsError;

    /// A copy that cannot be read is logged ([`UNREADABLE`](crate::UNREADABLE)),
    /// each time it comes.
    async fn next(&self) -> Result<Brought<Ticket>, NatsError> {
        let pulled = self.pulled().await?;
        // The server counts its deliveries for the consumer, to whichever copy.
        let redelivered = pulled.info().is_ok_and(|info| info.delivered > 1);
        let (message, acker) = pulled.split();
        let ticket = self.held.ticket(acker);
        Ok(match read(&self.prefix, &message) {
            Ok((stream, page)) => Brought::Notice(Notice {
                stream,
                head: page.plain_sequence().saturating_add(1),
                // One announced is read from its source.
                pages: Some(page)
                    .filter(|page| page.body.is_some())
                    .into_iter()
                    .collect(),
                trace: trace::of(&message).map(Arc::new),
                redelivered,
                ticket: Some(ticket),
            }),
            Err(event) => {
                tracing::warn!(
                    target: crate::UNREADABLE,
                    subject = %message.subject,
                    stream = %self.stream,
                    "a message that cannot be read, asked for again",
                );
                Brought::Unreadable(Unreadable { event, ticket })
            }
        })
    }

    async fn answer(&self, ticket: Ticket, answer: Answer) -> Result<(), NatsError> {
        let kind = match answer {
            Answer::Done => AckKind::Ack,
            Answer::Again(after) => AckKind::Nak(Some(TimeLimit::from(after).into())),
            Answer::Left => AckKind::Nak(None),
        };
        let acker = Arc::clone(&ticket.acker);
        // Said to be worked on after this, it would come again too late.
        drop(ticket);
        self.say(&acker, kind).await
    }

    /// What the server sent and the hub has not taken would wait for the consumer's
    /// [`AckWait`](crate::Settings::ack_wait) with nobody. The server is done with what it
    /// was asked for within a second.
    async fn leave(&self) -> Result<(), NatsError> {
        for message in self.pulls.lock().await.rest().await {
            let (_, acker) = message.split();
            self.say(&acker, AckKind::Nak(None)).await?;
        }
        Ok(())
    }

    /// JetStream gives a message that has no answer within its consumer's
    /// [`AckWait`](crate::Settings::ack_wait) to whoever asks next. Told that it is
    /// worked on, it waits as long again.
    async fn keep(&self) -> Result<Infallible, NatsError> {
        loop {
            self.time.sleep(self.every).await;
            for number in self.held.numbers() {
                if let Some(acker) = self.held.get(number) {
                    self.say(&acker, AckKind::Progress).await?;
                }
            }
        }
    }
}

/// The event that `message` carries, or announces with no content
/// ([`EventPage::announced`]), and its stream; or, where that cannot be read, which
/// event it is a copy of, if it says so. Its subject names the stream and its
/// id the sequence, the page only where there is no id of ours. One whose header names another
/// format than its event is damaged. An edition is no
/// stream that anybody knows (ruling 417).
fn read(
    prefix: &str,
    message: &async_nats::Message,
) -> Result<(StreamKey, EventPage), Option<(StreamKey, u64)>> {
    let stream = subject::stream(prefix, &message.subject);
    let stream = stream.filter(|cover| cover.unknown_edition().is_none());
    let Some(stream) = stream.and_then(|cover| StreamKey::try_from(&cover).ok()) else {
        return Err(None);
    };
    let named = message
        .headers
        .as_ref()
        .and_then(|headers| headers.get(async_nats::header::NATS_MESSAGE_ID))
        .and_then(|id| subject::sequence(&message.subject, id.as_str()));
    let page = EventPage::decode(message.payload.clone()).ok();
    // Bytes that are no event's can decode as a page with nothing in it.
    let page = page.filter(|page| page.sequence.is_some());
    let page = page.filter(|page| page.body.is_some() || *page == page.announced());
    let said = message.headers.as_ref();
    let said = said.and_then(|headers| headers.get(format::HEADER));
    let page = page.filter(|page| format::is_said(page, said.map(HeaderValue::as_str)));
    let page = page.filter(|page| named.is_none_or(|named| named == page.plain_sequence()));
    match page {
        Some(page) => Ok((stream, page)),
        None => Err(named.map(|sequence| (stream, sequence))),
    }
}

#[cfg(test)]
#[path = "durable.test.rs"]
mod tests;
