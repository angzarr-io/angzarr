//! [`RabbitFeed`]: a handler's queue, as the hub is told of it.
//!
//! It moves messages and keeps nothing of them but what each is answered by: no order,
//! no hold, no position and no count.

use std::sync::Arc;

use angzarr_bus::event_hub::{Answer, Brought, Feed, Notice, Unreadable};
use futures_util::{FutureExt as _, StreamExt as _};
use lapin::message::Delivery;
use lapin::options::BasicNackOptions;
use lapin::{Acker, Channel, Consumer};
use prost::bytes::Bytes;
use tokio::sync::Mutex;

use crate::{message, RabbitError};

/// AMQP's word for an end without a failure.
const GOODBYE: u16 = 200;

/// The messages of a handler's queue: what tells a hub of another process's events
/// ([`Hub::attach`](angzarr_bus::event_hub::Hub::attach)). Opened by
/// [`RabbitTransport::feed`](crate::RabbitTransport::feed).
///
/// It fails when its connection is lost, or its queue is removed, and the host opens
/// another ([`Connections`](crate::Connections)). What had no answer the server brings
/// again, to whichever copy is there.
///
/// The server is not told that a message is worked on ([`Feed::keep`]): it is its copy's
/// for as long as that is connected, up to 30 days.
pub struct RabbitFeed {
    pub(crate) queue: String,
    /// Closed with the feed, which gives back what had no answer ([`RabbitFeed::drop`]).
    pub(crate) channel: Channel,
    pub(crate) messages: Mutex<Consumer>,
}

impl Drop for RabbitFeed {
    /// The channel is closed, and its consumer not cancelled first, as the client would do.
    /// A message on its way to a consumer that is cancelled is given back as if the
    /// handler had asked for it again, and waits for the queue's whole delay
    /// ([`Settings::again_after`](crate::Settings::again_after)); one on its way to a
    /// channel that closes is another copy's at once. The close is sent as it is first
    /// polled, and nobody waits for the server's word.
    fn drop(&mut self) {
        let closed = self.channel.close(GOODBYE, "the feed is let go".into());
        drop(closed.now_or_never());
    }
}

/// What a message is answered by. Until it is, or its feed is dropped, the server gives the
/// message to no other copy.
pub struct Ticket(Acker);

impl RabbitFeed {
    fn lost(&self, why: String) -> RabbitError {
        RabbitError::Lost {
            queue: self.queue.clone(),
            ext_err_txt: why,
        }
    }

    async fn delivered(&self) -> Result<Delivery, RabbitError> {
        match self.messages.lock().await.next().await {
            Some(Ok(delivery)) => Ok(delivery),
            Some(Err(error)) => Err(self.lost(error.to_string())),
            None => Err(self.lost("the server cancelled the consumer".to_string())),
        }
    }
}

impl Feed for RabbitFeed {
    type Ticket = Ticket;
    type Error = RabbitError;

    /// A copy that cannot be read is logged ([`UNREADABLE`](crate::UNREADABLE)), each
    /// time it comes.
    async fn next(&self) -> Result<Brought<Ticket>, RabbitError> {
        let delivery = self.delivered().await?;
        // Of a message that any consumer had, given back or lost with it. The server's header
        // `x-delivery-count` counts only the lost ones.
        let redelivered = delivery.redelivered;
        let ticket = Ticket(delivery.acker);
        let read = message::read(&delivery.properties, &Bytes::from(delivery.data));
        Ok(match read {
            Ok((stream, page)) => Brought::Notice(Notice {
                stream,
                head: page.plain_sequence().saturating_add(1),
                // One announced is read from its source.
                pages: Some(page)
                    .filter(|page| page.body.is_some())
                    .into_iter()
                    .collect(),
                trace: message::trace_of(&delivery.properties).map(Arc::new),
                redelivered,
                ticket: Some(ticket),
            }),
            Err(event) => {
                tracing::warn!(
                    target: crate::UNREADABLE,
                    queue = %self.queue,
                    event = ?event,
                    "a message that cannot be read, asked for again",
                );
                Brought::Unreadable(Unreadable { event, ticket })
            }
        })
    }

    /// Again is after the queue's own delay, whatever is asked for
    /// ([`Settings::again_after`](crate::Settings::again_after)). An answer that the server
    /// does not hear has the message brought again, so it is no failure of the feed's; the
    /// loss of the connection is [`Feed::next`]'s to say.
    ///
    /// A message that a copy leaves ([`Answer::Left`]) has no answer either. Given back it
    /// would wait for that delay, or come here again; unanswered, it is another copy's as
    /// the feed is dropped, once what this one had begun is done.
    async fn answer(&self, Ticket(acker): Ticket, answer: Answer) -> Result<(), RabbitError> {
        drop(match answer {
            Answer::Left => return Ok(()),
            Answer::Done => acker.ack(Default::default()).await,
            Answer::Again(_) => {
                let requeue = BasicNackOptions {
                    requeue: true,
                    ..BasicNackOptions::default()
                };
                acker.nack(requeue).await
            }
        });
        Ok(())
    }
}
