//! [`RabbitFeed`]: a handler's queue, as the hub is told of it.
//!
//! It moves messages and keeps nothing of them but what each is answered by: no order,
//! no hold, no position and no count.

use std::convert::Infallible;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_bus::event_hub::{Answer, Brought, Feed, Notice, Unreadable};
use angzarr_bus::Time;
use angzarr_proto::time::{TimeLimit, Timestamp};
use futures_util::stream::FuturesUnordered;
use futures_util::StreamExt as _;
use lapin::message::Delivery;
use lapin::options::BasicNackOptions;
use lapin::{Acker, BasicProperties, Channel, Consumer};
use prost::bytes::Bytes;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::Mutex;

use crate::outlet::{Outlet, To};
use crate::{message, RabbitError};

/// The messages of a handler's queue: what tells a hub of another process's events
/// ([`Hub::attach`](angzarr_bus::event_hub::Hub::attach)). Opened by
/// [`RabbitTransport::feed`](crate::RabbitTransport::feed).
///
/// It fails when its connection is lost, or its queue is removed, and the host opens
/// another ([`Connections`](crate::Connections)). What had no answer the server brings
/// again, to whichever copy is there.
pub struct RabbitFeed {
    pub(crate) queue: String,
    /// Closed with the feed, which gives back what had no answer.
    pub(crate) _channel: Channel,
    pub(crate) messages: Mutex<Consumer>,
    pub(crate) outlet: Outlet,
    pub(crate) time: Arc<dyn Time>,
    /// From an answer, which waits for nobody, to [`Feed::keep`], which gives the message
    /// back.
    pub(crate) again: UnboundedSender<Again>,
    pub(crate) agains: Mutex<UnboundedReceiver<Again>>,
}

/// What a message is answered by. It has the message, which goes back whole. Until it is
/// answered, or its feed is dropped, the server gives the message to no other copy.
pub struct Ticket {
    acker: Acker,
    properties: BasicProperties,
    body: Bytes,
}

/// A message to be brought again, at a time.
pub(crate) struct Again {
    ticket: Ticket,
    at: Timestamp,
    /// The same moment, on the clock that never jumps.
    due: Duration,
}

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

    /// The message put at the end of its own queue, to be brought at its time, and the one
    /// that was brought let go once the server has the other: an end in between leaves two,
    /// never none. If it cannot be put there, it is held here until that time and then
    /// given back as it is.
    async fn gives_back(&self, again: Again) {
        let Ticket {
            acker,
            properties,
            body,
        } = again.ticket;
        let to = To {
            exchange: "",
            key: &self.queue,
            mandatory: true,
        };
        let properties = message::not_before(&properties, again.at);
        // An answer that does not reach the server is one that it did not have.
        match self.outlet.send(to, properties, &body).await {
            Ok(()) => drop(acker.ack(Default::default()).await),
            Err(why) => {
                tracing::debug!(queue = %self.queue, ?why, "a message is held here until its time");
                let left = again.due.saturating_sub(self.time.steady());
                self.time.sleep(left).await;
                let requeue = BasicNackOptions {
                    requeue: true,
                    ..BasicNackOptions::default()
                };
                drop(acker.nack(requeue).await);
            }
        }
    }
}

impl Feed for RabbitFeed {
    type Ticket = Ticket;
    type Error = RabbitError;

    /// A copy that cannot be read is logged ([`UNREADABLE`](crate::UNREADABLE)), each
    /// time it comes.
    async fn next(&self) -> Result<Brought<Ticket>, RabbitError> {
        let Delivery {
            data,
            properties,
            acker,
            ..
        } = self.delivered().await?;
        let body = Bytes::from(data);
        let read = message::read(&properties, &body);
        let ticket = Ticket {
            acker,
            properties,
            body,
        };
        Ok(match read {
            Ok((stream, page)) => Brought::Notice(Notice {
                stream,
                head: page.plain_sequence().saturating_add(1),
                pages: vec![page],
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

    /// An answer that the server does not hear has the message brought again, so it is no
    /// failure of the feed's; the loss of the connection is [`Feed::next`]'s to say.
    async fn answer(&self, ticket: Ticket, answer: Answer) -> Result<(), RabbitError> {
        match answer {
            Answer::Done => drop(ticket.acker.ack(Default::default()).await),
            Answer::Again(after) => {
                let after = Duration::from(TimeLimit::from(after));
                let now = self.time.now();
                let again = Again {
                    ticket,
                    at: now.checked_add(after).unwrap_or(Timestamp::MAX),
                    due: self.time.steady().saturating_add(after),
                };
                // The other end is this feed's own.
                drop(self.again.send(again));
            }
        }
        Ok(())
    }

    /// The server is told nothing: a message is its copy's for as long as that is
    /// connected ([`HOLDS`](crate::HOLDS)). This is where the messages asked for again are
    /// given back, all at once, for each waits for the server's word.
    async fn keep(&self) -> Result<Infallible, RabbitError> {
        let mut agains = self.agains.lock().await;
        let mut going = FuturesUnordered::new();
        poll_fn(|cx| {
            while let Poll::Ready(Some(again)) = agains.poll_recv(cx) {
                going.push(self.gives_back(again));
            }
            while let Poll::Ready(Some(())) = going.poll_next_unpin(cx) {}
            Poll::Pending
        })
        .await
    }
}
