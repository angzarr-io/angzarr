//! [`SubscribeFeed`]: another process's events, as they are committed there,
//! brought to a hub of this one.

use std::convert::Infallible;
use std::future::{poll_fn, Future};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;

use angzarr_bus::coded_diagnostic::Report;
use angzarr_bus::event_hub::{Answer, AnyFeed, Brought, Feed, Feeds, Notice, StreamKey};
use angzarr_bus::Scope;
use angzarr_ports::trace::TraceContext;
use angzarr_ports::{BoxFuture, StoreError, Time};
use angzarr_proto::v1::{EventBook, EventPage};
use angzarr_proto_transport_distributed::v1::{subscribe_response, SubscribeResponse};
use tokio::sync::Mutex;
use tonic::service::Interceptor;
use tonic::{Status, Streaming};

use crate::remote::{ended, unavailable};
use crate::RemoteStore;

/// A subscription to the events of each aggregate of a scope
/// (`EventStreamService.Subscribe`), as one [`Feed`]: what commits once it is
/// open.
///
/// **It asks for nothing older**, whatever the handler missed. An event past
/// the handler's position makes the hub read that stream from the position,
/// and no other. A stream with no later event, one that was deleted while the
/// handler was away among them, waits for one, or for management's backfill.
///
/// It lives as long as every one of its calls. However one of them ends (the writer
/// gone, a caller revoked, a subscriber too slow), the attachment ends with why, and
/// another is opened ([`Feeds`]): nothing here waits or tries again. What
/// is sent twice for it the hub drops.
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
/// nothing: the hub is told of its stream, reads it, fails, and holds that
/// stream alone.
///
/// The events are the writer's, sent once a commit is durable, so its store
/// shows every one told of: the hub's [`Events`](angzarr_bus::event_hub::Events)
/// is to read that same store, the [`RemoteStore`] this was opened on. The
/// writer awaits no answer: a handler's positions are its own.
pub struct SubscribeFeed {
    calls: Vec<Mutex<Streaming<SubscribeResponse>>>,
    /// Which of them is heard first next: a busy one keeps no other from its turn.
    first: AtomicUsize,
}

impl SubscribeFeed {
    /// Subscribe to the aggregates of `scope` at `store`: what commits there once this
    /// has answered.
    ///
    /// # Errors
    ///
    /// The writer is not reached, or refuses a subscription.
    pub async fn open<I: Interceptor + Clone>(
        store: &RemoteStore<I>,
        scope: &Scope,
    ) -> Result<SubscribeFeed, StoreError> {
        let mut calls = Vec::new();
        for aggregate in scope.aggregates() {
            calls.push(Mutex::new(store.subscribe(aggregate).await?));
        }
        let first = AtomicUsize::new(0);
        Ok(SubscribeFeed { calls, first })
    }

    /// The next answer of whichever call has one first.
    async fn heard(&self) -> Result<Option<SubscribeResponse>, Status> {
        let first = self.first.fetch_add(1, Ordering::Relaxed) % self.calls.len();
        let (after, before) = (&self.calls[first..], &self.calls[..first]);
        // Dropped, a call's wait loses nothing.
        let waits = after.iter().chain(before);
        let mut waits: Vec<_> = waits
            .map(|call| Box::pin(async { call.lock().await.message().await }))
            .collect();
        poll_fn(|cx| {
            let ready = waits
                .iter_mut()
                .find_map(|wait| match wait.as_mut().poll(cx) {
                    Poll::Ready(answer) => Some(answer),
                    Poll::Pending => None,
                });
            ready.map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }
}

impl<I> Feeds for RemoteStore<I>
where
    I: Interceptor + Clone + Send + Sync + 'static,
{
    /// Every copy would hear every event.
    fn is_a_broker(&self) -> bool {
        false
    }

    /// A [`SubscribeFeed`]: every handler hears every event, whatever its name.
    fn open<'a>(
        &'a self,
        _: &'a str,
        scope: &'a Scope,
        _: Arc<dyn Time>,
    ) -> BoxFuture<'a, Result<AnyFeed, Report>> {
        Box::pin(async move {
            let opened = SubscribeFeed::open(self, scope).await;
            (opened.map(AnyFeed::new)).map_err(|error| Report::of(&error))
        })
    }
}

impl Feed for SubscribeFeed {
    type Ticket = Infallible;
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<Infallible>, StoreError> {
        let answer = self.heard().await;
        let answer = answer.map_err(|status| unavailable(&status))?;
        let SubscribeResponse { what, trace } = answer.ok_or_else(ended)?;
        let Some(subscribe_response::What::Events(book)) = what else {
            return Err(ended());
        };
        let trace = trace.map(|trace| {
            Arc::new(TraceContext {
                traceparent: trace.traceparent,
                tracestate: trace.tracestate,
            })
        });
        Ok(Brought::Notice(Notice {
            trace,
            ..told(book)?
        }))
    }

    async fn answer(&self, ticket: Infallible, _: Answer) -> Result<(), StoreError> {
        match ticket {}
    }
}

/// `book` as the hub is told of it: its stream, up to its last event, with those
/// events that came with their payload. One without could not be upcast there: the
/// handler's own read of it says why.
fn told(book: EventBook) -> Result<Notice<Infallible>, StoreError> {
    let last = book.pages.last().map(EventPage::plain_sequence);
    let stream = StreamKey::try_from(&book.cover.unwrap_or_default())?;
    let mut pages = book.pages;
    pages.retain(|page| page.body.is_some());
    Ok(Notice {
        stream,
        head: last.map_or(0, |last| last.saturating_add(1)),
        pages,
        trace: None,
        redelivered: false,
        ticket: None,
    })
}

#[cfg(test)]
#[path = "feed.test.rs"]
mod tests;
