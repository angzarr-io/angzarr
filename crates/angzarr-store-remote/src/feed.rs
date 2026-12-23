//! [`SubscribeFeed`]: another process's events, as they are committed there,
//! brought to a hub of this one.

use angzarr_bus::event_hub::{Answer, Feed, Notice};
use angzarr_ports::StoreError;
use angzarr_proto::v1::Cover;
use tonic::service::Interceptor;

use crate::RemoteStore;

/// One subscription to the events of one aggregate, in every edition
/// (`EventStreamService.Subscribe`), as a [`Feed`].
pub struct SubscribeFeed {}

impl SubscribeFeed {
    /// Subscribe to `aggregate` at `store`, from `positions`, the handler's.
    pub async fn open<I: Interceptor + Clone>(
        store: &RemoteStore<I>,
        aggregate: &str,
        positions: &[(Cover, u64)],
    ) -> Result<SubscribeFeed, StoreError> {
        let _ = (store, aggregate, positions);
        Ok(SubscribeFeed {})
    }
}

impl Feed for SubscribeFeed {
    type Ticket = std::convert::Infallible;
    type Error = StoreError;

    async fn next(&self) -> Result<Notice<Self::Ticket>, StoreError> {
        std::future::pending().await
    }

    async fn answer(&self, ticket: Self::Ticket, _: Answer) -> Result<(), StoreError> {
        match ticket {}
    }
}

#[cfg(test)]
#[path = "feed.test.rs"]
mod tests;
