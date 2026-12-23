//! [`DurableFeed`]: a durable consumer's messages, as the hub is told of them.

use angzarr_bus::event_hub::{Answer, Feed, Notice};

use crate::NatsError;

/// The messages of a durable consumer: what tells a hub of another process's
/// events ([`Hub::attach`](angzarr_bus::event_hub::Hub::attach)). Opened by
/// [`NatsTransport::feed`](crate::NatsTransport::feed).
pub struct DurableFeed(());

/// What one delivery is answered by.
pub struct Ticket(());

impl Feed for DurableFeed {
    type Ticket = Ticket;
    type Error = NatsError;

    async fn next(&self) -> Result<Notice<Ticket>, NatsError> {
        std::future::pending().await
    }

    async fn answer(&self, _: Ticket, _: Answer) -> Result<(), NatsError> {
        Ok(())
    }
}
