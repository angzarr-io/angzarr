//! [`DurableFeed`]: a durable consumer's messages, as the hub is told of them.
//!
//! It moves messages and keeps nothing of them: no order, no hold, no position
//! and no count. Which stream and sequence a message is of is read from its
//! subject and its id, so one whose body does not decode still tells the hub
//! of its event, which the store has.

use angzarr_bus::event_hub::{Answer, Feed, Notice, StreamKey};
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::EventPage;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::{self, message::Acker, AckKind};
use futures_util::StreamExt as _;
use prost::Message as _;
use tokio::sync::Mutex;

use crate::{subject, NatsError};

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
    pub(crate) messages: Mutex<pull::Stream>,
}

/// What one delivery is answered by. It holds nothing of the message.
pub struct Ticket(Acker);

impl DurableFeed {
    fn pull_failed(&self, ext_err_txt: String) -> NatsError {
        NatsError::Pull {
            subscription: self.consumer.clone(),
            ext_err_txt,
        }
    }

    async fn pulled(&self) -> Result<jetstream::Message, NatsError> {
        match self.messages.lock().await.next().await {
            Some(Ok(message)) => Ok(message),
            Some(Err(error)) => Err(self.pull_failed(error.to_string())),
            None => Err(self.pull_failed("the consumer's messages ended".to_string())),
        }
    }

    /// `ticket`'s delivery answered `kind`. It is handed to the client, and
    /// nothing says that the server has it: a lost one has the message sent
    /// again.
    async fn answered(&self, ticket: &Ticket, kind: AckKind) -> Result<(), NatsError> {
        let answered = ticket.0.ack_with(kind).await;
        answered.map_err(|error| NatsError::Settle {
            subscription: self.consumer.clone(),
            ext_err_txt: error.to_string(),
        })
    }
}

impl Feed for DurableFeed {
    type Ticket = Ticket;
    type Error = NatsError;

    /// A message whose subject names no stream, or an edition, which nobody
    /// knows (ruling 417), is no event of angzarr's: it is terminated and
    /// logged ([`TERMINATED`](crate::TERMINATED)), never told.
    async fn next(&self) -> Result<Notice<Ticket>, NatsError> {
        loop {
            let message = self.pulled().await?;
            // What a message sent again carries is not told ([`Notice::pages`]).
            let first = message.info().is_ok_and(|info| info.delivered == 1);
            let (message, acker) = message.split();
            let ticket = Ticket(acker);
            let stream = subject::stream(&self.prefix, &message.subject);
            let stream = stream.filter(|cover| cover.unknown_edition().is_none());
            let stream = stream.and_then(|cover| StreamKey::try_from(&cover).ok());
            let Some(stream) = stream else {
                tracing::warn!(
                    target: crate::TERMINATED,
                    subject = %message.subject,
                    stream = %self.stream,
                    "a message whose subject names no stream, or an edition, terminated",
                );
                self.answered(&ticket, AckKind::Term).await?;
                continue;
            };
            let (head, page) = told(&message);
            return Ok(Notice {
                stream,
                head,
                pages: page.filter(|_| first).into_iter().collect(),
                ticket: Some(ticket),
            });
        }
    }

    async fn answer(&self, ticket: Ticket, answer: Answer) -> Result<(), NatsError> {
        let kind = match answer {
            Answer::Done => AckKind::Ack,
            Answer::Again(after) => AckKind::Nak(Some(TimeLimit::from(after).into())),
        };
        self.answered(&ticket, kind).await
    }
}

/// What `message` says of its stream: its head, and its event if it carries
/// one. The id names the sequence, the page only where there is no id of ours.
/// With neither it says that the stream is worth a look, no more: at head 0
/// the hub reads on from the handler's position, and answers it.
fn told(message: &async_nats::Message) -> (u64, Option<EventPage>) {
    let named = message
        .headers
        .as_ref()
        .and_then(|headers| headers.get(async_nats::header::NATS_MESSAGE_ID))
        .and_then(|id| subject::sequence(&message.subject, id.as_str()));
    let page = EventPage::decode(message.payload.clone()).ok();
    // Bytes that are no event's can decode as a page with nothing in it.
    let page = page.filter(|page| page.sequence.is_some() && page.body.is_some());
    let sequence = named.or_else(|| page.as_ref().map(EventPage::plain_sequence));
    let page = page.filter(|page| Some(page.plain_sequence()) == sequence);
    (
        sequence.map_or(0, |sequence| sequence.saturating_add(1)),
        page,
    )
}

#[cfg(test)]
#[path = "durable.test.rs"]
mod tests;
