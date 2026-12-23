//! [`SubscribeFeed`]: another process's events, as they are committed there,
//! brought to a hub of this one.

use std::convert::Infallible;

use angzarr_bus::event_hub::{Answer, Feed, Notice, StreamKey};
use angzarr_ports::{Cause, StoreError};
use angzarr_proto::v1::{Cover, EventBook};
use tokio::sync::Mutex;
use tonic::service::Interceptor;
use tonic::Streaming;

use crate::remote::{cursor, unavailable};
use crate::RemoteStore;

/// One subscription to the events of one aggregate, in every edition
/// (`EventStreamService.Subscribe`), as a [`Feed`]: what is past the
/// handler's positions, then what commits after. A handler of several
/// aggregates has one of these for each, all attached to its one hub.
///
/// It lives as long as the call. However that ends (the writer gone, a caller
/// revoked, a subscriber too slow), the attachment ends with why, and the
/// host opens another from the positions the handler has then, when it will:
/// nothing here waits or tries again. What is sent twice for it the hub drops.
///
/// **The host's channel needs HTTP/2 keepalive**
/// (`Endpoint::http2_keep_alive_interval` and `keep_alive_timeout`). A machine
/// that is gone closes nothing, and this only listens: on a channel without
/// it, which is tonic's default, the attachment would wait for ever and the
/// handler miss everything. No default is set here, for the channel is the
/// host's.
///
/// Why it ended is a [`StoreError::Unavailable`], whose cause has the gRPC
/// status as its arg `status`: `Unauthenticated` for a credential the writer
/// refuses, which no new attempt mends. An event the writer cannot upcast ends
/// the call too, at the same place at each attempt.
///
/// The events are the writer's, sent once a commit is durable, so its store
/// shows every one told of: the hub's [`Events`](angzarr_bus::event_hub::Events)
/// is to read that same store, the [`RemoteStore`] this was opened on. The
/// writer awaits no answer: a handler's positions are its own.
pub struct SubscribeFeed {
    books: Mutex<Streaming<EventBook>>,
}

impl SubscribeFeed {
    /// Subscribe to `aggregate` at `store`, from `positions`, the handler's
    /// (`Processed::processed`): each stream from the next sequence it needs,
    /// one that has no position from its first event. Those of other
    /// aggregates are passed over.
    ///
    /// # Errors
    ///
    /// The writer is not reached, or refuses the subscription.
    pub async fn open<I: Interceptor + Clone>(
        store: &RemoteStore<I>,
        aggregate: &str,
        positions: &[(Cover, u64)],
    ) -> Result<SubscribeFeed, StoreError> {
        let here = (positions.iter()).filter(|(stream, _)| stream.aggregate == aggregate);
        let seen = here.map(|(stream, next)| cursor(stream, *next)).collect();
        let books = store.subscribe(aggregate, seen).await?;
        Ok(SubscribeFeed {
            books: Mutex::new(books),
        })
    }
}

impl Feed for SubscribeFeed {
    type Ticket = Infallible;
    type Error = StoreError;

    async fn next(&self) -> Result<Notice<Infallible>, StoreError> {
        let mut books = self.books.lock().await;
        loop {
            let book = books.message().await;
            let book = book.map_err(|status| unavailable(&status))?;
            let book = book.ok_or_else(ended)?;
            if let Some(notice) = told(book)? {
                return Ok(notice);
            }
        }
    }

    async fn answer(&self, ticket: Infallible, _: Answer) -> Result<(), StoreError> {
        match ticket {}
    }
}

/// The writer ended the subscription and did not say why.
fn ended() -> StoreError {
    StoreError::transient(Cause::new("angzarr-store-remote-ended", []))
}

/// `book` as the hub is told of it: its stream, up to its last event, with the
/// event itself when it is one. None for a book of no event.
fn told(book: EventBook) -> Result<Option<Notice<Infallible>>, StoreError> {
    let Some(last) = book.pages.last() else {
        return Ok(None);
    };
    let head = last.plain_sequence().saturating_add(1);
    let stream = StreamKey::try_from(&book.cover.unwrap_or_default())?;
    let mut pages = book.pages;
    let page = if pages.len() == 1 { pages.pop() } else { None };
    Ok(Some(Notice {
        stream,
        head,
        page,
        ticket: None,
    }))
}

#[cfg(test)]
#[path = "feed.test.rs"]
mod tests;
